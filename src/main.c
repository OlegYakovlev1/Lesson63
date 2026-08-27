#include <stdio.h>
#include <string.h>
#include <stdatomic.h>

#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/semphr.h"

#include "driver/gpio.h"
#include "esp_adc/adc_oneshot.h"
#include "esp_adc/adc_cali.h"
#include "esp_adc/adc_cali_scheme.h"
#include "esp_log.h"
#include "esp_timer.h"
#include "esp_attr.h"

/* ------------------------------ Конфігурація ----------------------------- */

#define PIN_BTN_PARTS      GPIO_NUM_4    /* Кнопка 1: датчик деталей          */
#define PIN_BTN_ESTOP      GPIO_NUM_0    /* Кнопка 2: BOOT, аварійна зупинка  */
#define PIN_LED_ALARM      GPIO_NUM_2    /* Світлодіод тривоги                */

#define ADC_UNIT_USED      ADC_UNIT_1
#define ADC_CHAN_SENSOR    ADC_CHANNEL_0 /* ADC1_CH0 == GPIO1 на ESP32-S3     */

#define REPORT_BUF_SIZE    192           /* Спільний буфер звіту              */
#define TASK_PERIOD_MS     1000           /* "Раз на секунду" з умови         */
#define TASK2_PHASE_MS     400           /* Зсув фази Task 2 (див. нижче)     */
#define DEBOUNCE_US        200000        /* 200 мс антидребезг у ISR          */

/* Пріоритети. Task 3 мусить бути найвищою в системі. */
#define PRIO_CONVEYOR      5
#define PRIO_EMERGENCY     (configMAX_PRIORITIES - 3)   /* значно вище за все */

#define MUTEX_TIMEOUT      pdMS_TO_TICKS(100)  /* R3: жодного вічного чекання */

static const char *TAG_C1 = "CORE0/T1";
static const char *TAG_C2 = "CORE1/T2";
static const char *TAG_EM = "EMERGENCY";

/* ---------------------- Спільні ресурси та їх охорона --------------------- */

/* [Ресурс 1] Лічильник деталей. Пишеться з ISR -> охорона мусить бути ISR-safe.
 * portMUX_INITIALIZER_UNLOCKED створює spinlock, що працює МІЖ ЯДРАМИ.       */
static portMUX_TYPE      g_counter_mux   = portMUX_INITIALIZER_UNLOCKED;
static volatile uint32_t g_parts_counter = 0;

/* [Ресурс 2] Спільний буфер звіту. Довга неатомарна робота -> м'ютекс з
 * успадкуванням пріоритету.                                                  */
static char              g_report[REPORT_BUF_SIZE];
static SemaphoreHandle_t g_report_mutex = NULL;

/* [Сигнал] ISR аварійної кнопки -> Task 3. Бінарний семафор.                 */
static SemaphoreHandle_t g_estop_sem = NULL;

/* [Стан] Аварійний прапорець. Lock-free, читається звідусіль, у т.ч. з ISR.  */
static atomic_bool g_system_halted = false;

/* Хендли задач - лише для логів/діагностики, НЕ для vTaskSuspend (правило R4) */
static TaskHandle_t g_task1_h = NULL;
static TaskHandle_t g_task2_h = NULL;

/* АЦП */
static adc_oneshot_unit_handle_t g_adc_handle = NULL;
static adc_cali_handle_t         g_adc_cali   = NULL;

/* ============================== ПЕРЕРИВАННЯ ============================== */

/*
 * ISR кнопки 1 - "проїхала деталь".
 *
 * Правило "в ISR тільки те, що не блокується":
 *   - portENTER_CRITICAL_ISR / portEXIT_CRITICAL_ISR - ISR-safe захоплення
 *     spinlock'а. Секція гранично коротка: інкремент одного слова.
 *   - esp_timer_get_time() - IRAM-safe, тому антидребезг можна робити тут.
 *   - Жодних ESP_LOGx, malloc, xSemaphoreTake - вони не ISR-safe.
 */
static void IRAM_ATTR isr_parts_sensor(void *arg)
{
    static volatile int64_t last_us = 0;
    int64_t now_us = esp_timer_get_time();

    if (now_us - last_us < DEBOUNCE_US) {
        return;                       /* дребезг контактів - ігноруємо        */
    }
    last_us = now_us;

    /* Якщо конвеєр аварійно зупинений - деталі не рахуємо.
     * atomic_load безпечний в ISR: lock-free, нічого не блокує.              */
    if (atomic_load(&g_system_halted)) {
        return;
    }

    portENTER_CRITICAL_ISR(&g_counter_mux);
    g_parts_counter++;
    portEXIT_CRITICAL_ISR(&g_counter_mux);
}

/*
 * ISR кнопки 2 - аварійна зупинка.
 *
 * Уся робота ISR: віддати бінарний семафор і попросити перепланування.
 * Важка логіка (лог, GPIO, запис у буфер під м'ютексом) винесена у Task 3 -
 * канонічний патерн "ISR -> deferred processing".
 */
static void IRAM_ATTR isr_emergency_stop(void *arg)
{
    static volatile int64_t last_us = 0;
    int64_t now_us = esp_timer_get_time();

    if (now_us - last_us < DEBOUNCE_US) {
        return;
    }
    last_us = now_us;

    BaseType_t must_yield = pdFALSE;

    /* FromISR-версія обов'язкова: звичайний xSemaphoreGive() з переривання
     * зруйнує планувальник.                                                  */
    xSemaphoreGiveFromISR(g_estop_sem, &must_yield);

    /* Негайне перемикання на Task 3 ще до виходу з ISR: реакція - мікросекунди,
     * а не "колись на наступному тику".                                       */
    if (must_yield == pdTRUE) {
        portYIELD_FROM_ISR();
    }
}

/* ============================ ДОПОМІЖНІ ФУНКЦІЇ =========================== */

/* Атомарний знімок лічильника: критична секція - рівно на одне читання.
 * Саме ця функція дозволяє Task 1 НЕ тримати spinlock, коли вона бере
 * м'ютекс (правило R2).                                                      */
static inline uint32_t parts_counter_snapshot(void)
{
    uint32_t value;
    portENTER_CRITICAL(&g_counter_mux);
    value = g_parts_counter;
    portEXIT_CRITICAL(&g_counter_mux);
    return value;
}

static int adc_read_sensor(void)
{
    int raw = 0;
    if (adc_oneshot_read(g_adc_handle, ADC_CHAN_SENSOR, &raw) != ESP_OK) {
        return -1;
    }
    return raw;
}

static int adc_raw_to_mv(int raw)
{
    int mv = 0;
    if (raw < 0 || g_adc_cali == NULL) {
        return -1;
    }
    if (adc_cali_raw_to_voltage(g_adc_cali, raw, &mv) != ESP_OK) {
        return -1;
    }
    return mv;
}

/* ================================= ЗАДАЧІ ================================= */

/*
 * TASK 1 - ядро 0. Швидкість конвеєра -> ПОЧАТОК спільного звіту.
 *
 * Порядок дій демонструє правило R2:
 *   Крок 1: знімок лічильника (spinlock узятий і ВІДПУЩЕНИЙ);
 *   Крок 2: обчислення (жодного лока не тримаємо);
 *   Крок 3: м'ютекс -> запис у буфер -> віддати м'ютекс.
 * Два локи ніде не перетинаються у часі => кругове очікування неможливе.
 */
static void task1_conveyor_rate(void *arg)
{
    uint32_t   prev_count = parts_counter_snapshot();
    TickType_t last_wake  = xTaskGetTickCount();

    while (1) {
        vTaskDelayUntil(&last_wake, pdMS_TO_TICKS(TASK_PERIOD_MS));

        /* R4: кооперативна зупинка в точці, де ми НЕ тримаємо жодного лока. */
        if (atomic_load(&g_system_halted)) {
            ESP_LOGW(TAG_C1, "Конвеєр зупинено - задача засинає назавжди.");
            vTaskSuspend(NULL);
            continue;
        }

        /* --- Крок 1: короткий знімок під spinlock --- */
        uint32_t now_count = parts_counter_snapshot();

        /* --- Крок 2: математика без жодних локів --- */
        uint32_t delta = now_count - prev_count;   /* коректно і при переповненні */
        prev_count = now_count;
        uint32_t rate_ppm = delta * (60000U / TASK_PERIOD_MS);   /* деталі/хв */

        /* --- Крок 3: спільний ресурс під м'ютексом, з таймаутом (R3) --- */
        if (xSemaphoreTake(g_report_mutex, MUTEX_TIMEOUT) == pdTRUE) {
            /* Task 1 ФОРМУЄ звіт з нуля (snprintf, не дозапис): вона "власник"
             * початку рядка. Task 2 потім дописує свою частину.              */
            snprintf(g_report, REPORT_BUF_SIZE,
                     "[RPT] parts=%lu  rate=%lu ppm",
                     (unsigned long)now_count, (unsigned long)rate_ppm);
            xSemaphoreGive(g_report_mutex);
        } else {
            /* Замість вічного зависання - діагностика (R3). */
            ESP_LOGE(TAG_C1, "М'ютекс звіту не взято за %d мс - цикл пропущено",
                     (int)pdTICKS_TO_MS(MUTEX_TIMEOUT));
        }
    }
}

/*
 * TASK 2 - ядро 1. АЦП -> ДОПИСУЄ у той самий спільний звіт і друкує його.
 *
 * Це справжній міжʼядерний доступ: Task 1 пише в буфер з ядра 0, Task 2 -
 * з ядра 1, фізично одночасно. Без м'ютекса ми отримали б "розірваний" рядок
 * (torn write) або вихід за межі масиву, бо strnlen() у Task 2 читав би
 * довжину, яку Task 1 у цю ж мить змінює.
 *
 * TASK2_PHASE_MS зсуває фазу так, щоб Task 2 стабільно дописувала ПІСЛЯ Task 1
 * у межах однієї секунди. Це лише про ЛОГІЧНИЙ порядок звіту. Цілісність даних
 * гарантує м'ютекс, а не зсув фази - на таймінги як на синхронізацію
 * покладатись не можна.
 */
static void task2_sensor_append(void *arg)
{
    vTaskDelay(pdMS_TO_TICKS(TASK2_PHASE_MS));
    TickType_t last_wake = xTaskGetTickCount();

    while (1) {
        if (atomic_load(&g_system_halted)) {
            ESP_LOGW(TAG_C2, "Конвеєр зупинено - задача засинає назавжди.");
            vTaskSuspend(NULL);
            continue;
        }

        /* Читання АЦП - ПОЗА м'ютексом. Тримати спільний буфер замкненим під
         * час звернення до драйвера означало б штучно розтягнути критичну
         * секцію і час, на який блокується аварійна Task 3.                  */
        int raw = adc_read_sensor();
        int mv  = adc_raw_to_mv(raw);

        if (xSemaphoreTake(g_report_mutex, MUTEX_TIMEOUT) == pdTRUE) {
            size_t len = strnlen(g_report, REPORT_BUF_SIZE);
            if (len < REPORT_BUF_SIZE - 1) {
                if (mv >= 0) {
                    snprintf(g_report + len, REPORT_BUF_SIZE - len,
                             " | adc=%d (%d mV)", raw, mv);
                } else {
                    snprintf(g_report + len, REPORT_BUF_SIZE - len,
                             " | adc=%d", raw);
                }
            }
            /* Друкуємо КОПІЮ, а не тримаємо м'ютекс під час ESP_LOG:
             * логування може блокуватись на UART, а це знову затримка для
             * аварійної задачі.                                              */
            char snapshot[REPORT_BUF_SIZE];
            memcpy(snapshot, g_report, REPORT_BUF_SIZE);
            xSemaphoreGive(g_report_mutex);

            ESP_LOGI(TAG_C2, "%s", snapshot);
        } else {
            ESP_LOGE(TAG_C2, "М'ютекс звіту не взято - цикл пропущено");
        }

        vTaskDelayUntil(&last_wake, pdMS_TO_TICKS(TASK_PERIOD_MS));
    }
}

/*
 * TASK 3 - АВАРІЙНА ЗУПИНКА. Найвищий пріоритет у системі.
 *
 * У нормальному стані задача стоїть на xSemaphoreTake(portMAX_DELAY) у стані
 * Blocked: планувальник її взагалі не розглядає - 0% CPU, нуль перемикань
 * контексту. Це і є "спить, не споживаючи процесорного часу".
 *
 * portMAX_DELAY тут ДОЗВОЛЕНИЙ і правильний (R3 його не забороняє для
 * очікування ПОДІЇ): ми чекаємо не на зайнятий ресурс, а на сигнал, і не
 * тримаємо при цьому жодного лока - тобто нікого не блокуємо.
 */
static void task3_emergency(void *arg)
{
    while (1) {
        /* Блокуємось до сигналу з ISR. */
        if (xSemaphoreTake(g_estop_sem, portMAX_DELAY) != pdTRUE) {
            continue;
        }

        int64_t t0 = esp_timer_get_time();

        /* 1) Спершу - атомарний прапорець. Виставляємо ДО будь-яких блокуючих
         *    операцій: щойно він true, ISR датчика перестає рахувати деталі, а
         *    конвеєрні задачі зупиняться на своїй наступній ітерації. Ця дія
         *    lock-free, тому її неможливо заблокувати або відкласти.         */
        atomic_store(&g_system_halted, true);

        /* 2) Індикатор тривоги: просте GPIO, локів не потребує (єдиний писач) */
        gpio_set_level(PIN_LED_ALARM, 1);

        /* 3) Фізично блокуємо конвеєр - відключаємо переривання датчика
         *    деталей. Робимо це з ЗАДАЧІ, а не з ISR: gpio_intr_disable()
         *    не гарантовано ISR-safe.                                        */
        gpio_intr_disable(PIN_BTN_PARTS);

        /* 4) "Безпечно записати у буфер звіту" - під тим самим м'ютексом.
         *
         *    ОСЬ ДЛЯ ЧОГО ТУТ М'ЮТЕКС, А НЕ БІНАРНИЙ СЕМАФОР: у цю мить буфер
         *    може тримати Task 1 (ядро 0) або Task 2 (ядро 1) з пріоритетом 5.
         *    Успадкування пріоритету підіймає власника до пріоритету Task 3,
         *    він добігає свою коротку критичну секцію і віддає м'ютекс. Ми
         *    отримуємо буфер за мікросекунди, а не чекаємо, поки низько-
         *    пріоритетну задачу колись поставлять на процесор.
         *
         *    Таймаут залишаємо навіть тут (R3). Якщо ресурс усе ж не
         *    звільнився - аварійна зупинка МУСИТЬ відбутись: LED, прапорець і
         *    відключення датчика вже зроблені у кроках 1-3, тому ми
         *    перезаписуємо буфер в обхід лока і гучно про це повідомляємо.
         *    Безпека важливіша за красу звіту.                               */
        if (xSemaphoreTake(g_report_mutex, MUTEX_TIMEOUT) == pdTRUE) {
            snprintf(g_report, REPORT_BUF_SIZE, "SYSTEM HALTED!");
            xSemaphoreGive(g_report_mutex);
            ESP_LOGE(TAG_EM, "SYSTEM HALTED! (реакція %lld мкс, звіт замінено)",
                     esp_timer_get_time() - t0);
        } else {
            snprintf(g_report, REPORT_BUF_SIZE, "SYSTEM HALTED!");
            ESP_LOGE(TAG_EM, "SYSTEM HALTED! М'ЮТЕКС НЕ ВІДПУСТИЛИ ЗА %d мс - "
                             "запис в обхід лока (аварійний режим)",
                     (int)pdTICKS_TO_MS(MUTEX_TIMEOUT));
        }

        ESP_LOGE(TAG_EM, "Фінальний звіт: %s", g_report);

        /* Діагностика: конвеєр уже зупинений (прапорець + вимкнене переривання
         * датчика), але самі задачі ще спять у vTaskDelayUntil і "втягнуться"
         * у Suspended протягом наступної секунди - це ціна КООПЕРАТИВНОЇ
         * зупинки (R4). Ми свідомо платимо цю секунду замість того, щоб
         * ризикнути назавжди замкнути буфер чужим vTaskSuspend().
         * Коди станів: 0=Running, 1=Ready, 2=Blocked, 3=Suspended.            */
        ESP_LOGW(TAG_EM, "Task1 стан=%d, Task2 стан=%d (очікуємо 3=Suspended "
                         "протягом <= %d мс)",
                 (int)eTaskGetState(g_task1_h), (int)eTaskGetState(g_task2_h),
                 TASK_PERIOD_MS);

        /* Повертаємось у Blocked: система лишається зупиненою, Task 3 знову
         * не споживає CPU.                                                    */
    }
}

/* ============================= ІНІЦІАЛІЗАЦІЯ ============================== */

static void hardware_init(void)
{
    /* Світлодіод тривоги */
    gpio_config_t led_cfg = {
        .pin_bit_mask = 1ULL << PIN_LED_ALARM,
        .mode         = GPIO_MODE_OUTPUT,
        .pull_up_en   = GPIO_PULLUP_DISABLE,
        .pull_down_en = GPIO_PULLDOWN_DISABLE,
        .intr_type    = GPIO_INTR_DISABLE,
    };
    ESP_ERROR_CHECK(gpio_config(&led_cfg));
    gpio_set_level(PIN_LED_ALARM, 0);

    /* Обидві кнопки: вхід, внутрішній pull-up, переривання по спаду (на GND) */
    gpio_config_t btn_cfg = {
        .pin_bit_mask = (1ULL << PIN_BTN_PARTS) | (1ULL << PIN_BTN_ESTOP),
        .mode         = GPIO_MODE_INPUT,
        .pull_up_en   = GPIO_PULLUP_ENABLE,
        .pull_down_en = GPIO_PULLDOWN_DISABLE,
        .intr_type    = GPIO_INTR_NEGEDGE,
    };
    ESP_ERROR_CHECK(gpio_config(&btn_cfg));

    /* АЦП: one-shot режим + калібрування (curve fitting на ESP32-S3) */
    adc_oneshot_unit_init_cfg_t adc_init = {
        .unit_id  = ADC_UNIT_USED,
        .ulp_mode = ADC_ULP_MODE_DISABLE,
    };
    ESP_ERROR_CHECK(adc_oneshot_new_unit(&adc_init, &g_adc_handle));

    adc_oneshot_chan_cfg_t chan_cfg = {
        .atten    = ADC_ATTEN_DB_12,
        .bitwidth = ADC_BITWIDTH_DEFAULT,
    };
    ESP_ERROR_CHECK(adc_oneshot_config_channel(g_adc_handle, ADC_CHAN_SENSOR,
                                               &chan_cfg));

#if ADC_CALI_SCHEME_CURVE_FITTING_SUPPORTED
    adc_cali_curve_fitting_config_t cali_cfg = {
        .unit_id  = ADC_UNIT_USED,
        .chan     = ADC_CHAN_SENSOR,
        .atten    = ADC_ATTEN_DB_12,
        .bitwidth = ADC_BITWIDTH_DEFAULT,
    };
    if (adc_cali_create_scheme_curve_fitting(&cali_cfg, &g_adc_cali) != ESP_OK) {
        g_adc_cali = NULL;      /* не критично - звітуємо лише raw            */
    }
#endif
}

void app_main(void)
{
    ESP_LOGI("BOOT", "Lesson 63: spinlock vs mutex vs semaphore, ядер: %d",
             portNUM_PROCESSORS);

    /* --- ПОРЯДОК ІНІЦІАЛІЗАЦІЇ - теж частина захисту від дедлоку/крашу ---
     * Спершу об'єкти синхронізації, потім задачі, і ТІЛЬКИ В КІНЦІ -
     * реєстрація ISR. Якщо переривання прилетить раніше, ніж створений
     * g_estop_sem, xSemaphoreGiveFromISR(NULL) впаде в паніку.               */

    g_report_mutex = xSemaphoreCreateMutex();      /* ЗАХИСТ ресурсу          */
    g_estop_sem    = xSemaphoreCreateBinary();     /* СИГНАЛІЗАЦІЯ            */
    configASSERT(g_report_mutex != NULL && g_estop_sem != NULL);

    snprintf(g_report, REPORT_BUF_SIZE, "[RPT] init");

    hardware_init();

    /* Task 3 створюємо ПЕРШОЮ: аварійний захист має бути готовий раніше, ніж
     * поїде конвеєр. Прив'язана до ядра 0 - того самого, де Task 1, щоб було
     * добре видно витіснення за пріоритетом.                                 */
    xTaskCreatePinnedToCore(task3_emergency, "t3_emergency", 4096, NULL,
                            PRIO_EMERGENCY, NULL, 0);

    xTaskCreatePinnedToCore(task1_conveyor_rate, "t1_rate", 4096, NULL,
                            PRIO_CONVEYOR, &g_task1_h, 0);   /* ядро 0 */
    xTaskCreatePinnedToCore(task2_sensor_append, "t2_sensor", 4096, NULL,
                            PRIO_CONVEYOR, &g_task2_h, 1);   /* ядро 1 */

    /* ISR-сервіс і хендлери - останніми. */
    ESP_ERROR_CHECK(gpio_install_isr_service(0));
    ESP_ERROR_CHECK(gpio_isr_handler_add(PIN_BTN_PARTS, isr_parts_sensor, NULL));
    ESP_ERROR_CHECK(gpio_isr_handler_add(PIN_BTN_ESTOP, isr_emergency_stop, NULL));

    ESP_LOGI("BOOT", "Готово. GPIO%d = деталь, GPIO%d (BOOT) = АВАРІЯ.",
             PIN_BTN_PARTS, PIN_BTN_ESTOP);
    /* app_main завершується, його задачу видаляє IDF - наші три задачі живуть */
}
