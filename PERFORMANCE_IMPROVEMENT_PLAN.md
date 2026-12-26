# برنامه جامع بهینه‌سازی پرفورمنس و دقت زمان‌بندی (`oms_scheduler`)

این سند شامل بهترین راهکار معماری و پیاده‌سازی برای هر یک از ۷ گلوگاه شناسایی‌شده در بررسی پرفورمنس پروژه است. تمام ایده‌ها به گونه‌ای طراحی شده‌اند که **کمترین تغییر ساختاری** را داشته باشند و **هیچ تداخلی** با بخش‌های موجود پروژه (`main.py`، `web_ui.py`، `ui/index.html`، `execution_worker.py`، `mock_server.py`، `verify_e2e.py` و فایل‌های `config.json` و `logs/*.jsonl` قبلی) ایجاد نکنند.

---

## اصول تضمین عدم تداخل (Zero-Conflict Architecture Rules)

برای اینکه پس از اعمال این بهبودها هیچ بخشی از پروژه (تست‌ها، رابط وب، CLI یا لاگ‌های قدیمی) دچار خطا نشود، تمام تغییرات از این ۵ اصل پیروی می‌کنند:

1. **تغییرات کاملاً افزایشی در کانفیگ (`Additive Config`):** تمام کلیدهای جدید با مقادیر پیش‌فرض امن به `DEFAULT_CONFIG` در [config_manager.py](file:///c:/GitHub/oms_scheduler/config_manager.py) اضافه می‌شوند. به دلیل وجود `_deep_merge`، فایل‌های `config.json` فعلی بدون نیاز به ویرایش دستی به کار خود ادامه می‌دهند.
2. **حفظ کامل امضای توابع عمومی (API Compatibility):** امضای توابع فعلی (`sync_ntp_offset`، `execute_scheduled_burst`، `analyze_log_file` و مسیرهای `/api/*`) شکسته نمی‌شوند و پارامترهای جدید صرفاً اختیاری (keyword-only با مقدار پیش‌فرض) خواهند بود.
3. **سازگاری کامل لاگ‌های JSONL قدیم و جدید:** فیلدهای تله‌متری جدید به `BurstRecord` با مقدار پیش‌فرض `None` اضافه می‌شوند. `calibrator.py` در صورت نبودن فیلدهای جدید در لاگ‌های قدیمی، به‌صورت خودکار به منطق قبلی (fallback) برمی‌گردد.
4. **پاس شدن ۱۰۰٪ تست‌های `verify_e2e.py` و `mock_server.py`:** رفتار پیش‌فرض در محیط `mock` (مانند ارسال کامل ۴ درخواست و استفاده مجدد از کانکشن اول در RTT کوتاه) دست‌نخورده باقی می‌ماند.
5. **ایمنی چندپلتفرمی (Windows + Linux VPS):** تمام بهینه‌سازی‌های سطح سیستم‌عامل ویندوز (`ctypes` / `kernel32`) پشت شرط `sys.platform == "win32"` و درون Context Manager با بازگردانی تضمینی در `__exit__` قرار می‌گیرند.

---

## ۱. همگام‌سازی NTP چندنمونه‌ای با فیلتر کمترین تاخیر + قفل روی `perf_counter`

- **اولویت:** بحرانی ۱ | **اثر تخمینی:** حذف **±۲۰۰ تا ۸۰۰+ ms** خطای ساعت
- **فایل‌های مرتبط:** [clock_sync.py](file:///c:/GitHub/oms_scheduler/clock_sync.py)، [scheduler.py](file:///c:/GitHub/oms_scheduler/scheduler.py)، [config_manager.py](file:///c:/GitHub/oms_scheduler/config_manager.py)

### مشکل فعلی
در `sync_ntp_offset` از هر سرور فقط **یک نمونه** گرفته می‌شود و بدون فیلتر کردن `delay_sec` صرفاً `median` محاسبه می‌شود. در تست مستقیم روی سیستم، `time.cloudflare.com` با `delay = 1524 ms` بیش از ۵۲۰ms آفست پرت داد. همچنین مبنای زمان در `scheduler.py` (خط ۵۲۶) دوباره از `time.time() + ntp_offset_sec` ساخته می‌شود که در برابر اصلاح ساعت ویندوز (`w32time`) آسیب‌پذیر است.

### بهترین ایده بهبود (بدون تداخل)
1. **نمونه‌گیری چندگانه با فیلتر `Min-Delay` (Best-of-N):**
   - پارامتر اختیاری `samples_per_server: int = 5` به `sync_ntp_offset()` اضافه شود (خوانده‌شده از `timing.ntp_samples_per_server`).
   - برای هر سرور، ۵ پکت با فاصله کوتاه (`~40–60 ms`) ارسال شود (همه سرورها به صورت موازی در `ThreadPoolExecutor`).
   - چون در پروتکل NTP حداکثر خطای نامتقارن مسیر دقیقاً برابر `delay / 2` است، از بین نمونه‌های موفق هر سرور **فقط نمونه دارای کمترین `delay_sec`** به عنوان نماینده آن سرور انتخاب می‌شود.
2. **حذف سرورهای پرت (Outlier Rejection):**
   - پس از انتخاب بهترین نمونه هر سرور، کمترین تاخیر کل را `d_min` می‌نامیم.
   - سرورهایی که `delay_sec > max(2.5 * d_min, d_min + 0.15)` دارند (یا آفست آن‌ها بیش از `100 ms` با میانه سرورهای کم‌تاخیر فاصله دارد) کنار گذاشته می‌شوند و `median` روی سرورهای سالم گرفته می‌شود (در صورت نبود نمونه کافی، به کم‌تاخیرترین نمونه fallback می‌کند).
   - افزودن سرورهای کم‌تاخیرتر منطقه‌ای مانند `ir.pool.ntp.org` و `ntp.day.ir` به لیست پیشنهادی (در کنار `time.google.com` و `pool.ntp.org`).
3. **قفل کردن ساعت NTP روی `time.perf_counter()` (Monotonic Anchoring):**
   - هنگام دریافت هر پاسخ NTP موفق، هم‌زمان `perf_counter()` ثبت شده و فیلد `synced_perf: float = 0.0` به `NTPSyncResult` اضافه شود.
   - در `scheduler.py` (خط ۵۲۶)، به جای `anchor_ntp_epoch = time.time() + ntp_offset_sec`، اگر `ntp_sync_result` معتبر بود از رابطه زیر استفاده شود:
     ```python
     anchor_perf = time.perf_counter()
     anchor_ntp_epoch = ntp_sync_result.synced_ntp_epoch + (anchor_perf - ntp_sync_result.synced_perf)
     ```
   - با این کار حتی اگر سرویس `w32time` ویندوز وسط انتظار ساعت سیستم را ۵۰۰ms تغییر دهد، لحظه شلیک حتی ۱ میکروثانیه هم جابه‌جا نمی‌شود.
4. **کاهش آستانه ری‌سینک پیش از شلیک:**
   - در `scheduler.py` (خط ۴۴۴)، آستانه ری‌سینک NTP از `> 60s` به `> 25s` کاهش یابد و در `T - 20s` اجرا شود.
5. **ابزار تکمیلی غیرتهاجمی (HTTP `Date` Edge Probe):**
   - افزودن تابع مستقل `probe_http_server_clock(session, url)` که در بخش تست پینگ (اختیاری) با رصد لحظه تغییر ثانیه هدر `Date` سرور کارگزاری، اختلاف ساعت سیستم را **مستقیماً با خود کارگزاری** (مستقل از UDP/NTP بین‌المللی) با دقت ~۱۰ms برآورد و نمایش دهد.

### تضمین عدم تداخل
- امضای `sync_ntp_offset(servers=..., timeout_sec=...)` حفظ می‌شود و در `skip_ntp_sync=True` یا `ntp_offset_override` (مورد استفاده در `mock_server.py` و `verify_e2e.py`) دقیقاً مسیر قدیمی اجرا می‌شود.
- خروجی `/api/benchmark` در `web_ui.py` ساختار قبلی را حفظ می‌کند و فقط فیلدهای اطلاعاتی جدید (`best_delay_ms`, `outliers_filtered`) به آن اضافه می‌شود.

---

## ۲. دیسپچر Time-Paced Non-Blocking برای Burst (حذف تاخیر زنجیره‌ای)

- **اولویت:** بحرانی ۲ | **اثر تخمینی:** حذف **+۴۶۰ تا +۶۳۳ ms** تاخیر روی درخواست‌های دوم به بعد
- **فایل‌های مرتبط:** [scheduler.py](file:///c:/GitHub/oms_scheduler/scheduler.py)، [config_manager.py](file:///c:/GitHub/oms_scheduler/config_manager.py)

### مشکل فعلی
در [scheduler.py](file:///c:/GitHub/oms_scheduler/scheduler.py#L533-L595) حلقه Burst کاملاً همگام (Blocking) است. وقتی در شلوغی ۰۸:۴۵ پاسخ درخواست اول `955 ms` طول کشید، درخواست دوم به جای `08:45:00.333` در `08:45:00.904` ارسال شد (`+571 ms` تاخیر). اگر درخواست اول چند میلی‌ثانیه زودتر رفته و ریجکت شده بود، درخواست دوم نزدیک به ۱ ثانیه پس از باز شدن بازار ارسال می‌شد.

### بهترین ایده بهبود (بدون تداخل)
1. **معماری `Time-Paced Connection Pool` (ترد زمان‌بند بدون I/O + کارگرهای از پیش آماده):**
   - افزودن کلید `burst.dispatch_mode` با دو حالت `"paced"` (جدید) و `"sequential"` (قدیمی جهت fallback) و کلید `burst.connection_pool_size: 2` (محدود به `min(burst_count, 3)` برای جلوگیری از حساسیت WAF).
   - **ترد زمان‌بند اصلی (Main Timing Thread):** هیچ درخواست شبکه‌ای را مستقیم `send()` نمی‌کند. فقط با `precise_wait_perf` روی زمان‌های از پیش محاسبه‌شده (`T0`, `T0 + g1`, `T0 + g1 + g2`, ...) بیدار می‌شود و یک `threading.Event` را برای اولین سلات آماده در استخر (`WorkerSlot`) ست می‌کند (سربار بیدار کردن ترد آماده < `0.05 ms`).
   - **استخر سلات‌های از پیش گرم‌شده (`WorkerSlot`):**
     - هر سلات یک `Curl` / `Session` گرم و یک ترد آماده در حالت انتظار روی `Event` دارد.
     - برای اشتراک کش DNS و TLS Session بین سلات‌ها، از یک `CurlShare` مشترک استفاده می‌شود.
     - **نکته کلیدی برای Reuse حداکثری:** در زمان شلیک هر درخواست، ابتدا سلات #0 (اگر آزاد است) انتخاب می‌شود و **فقط در صورتی که سلات #0 هنوز منتظر پاسخ سرور باشد**، سلات #1 شلیک می‌کند!
2. **زمان‌بندی بر پایه `T0` بدون دریفت تجمعی:**
   - زمان هدف هر درخواست پیش از شروع Burst محاسبه می‌شود: `scheduled_perf[i] = scheduled_perf[i-1] + rng.uniform(min_gap_ms, max_gap_ms) / 1000.0`.
   - به این ترتیب حتی اگر پاسخ درخواست #1 یک ثانیه طول بکشد، درخواست #2 دقیقاً با فاصله `360–420 ms` (با رعایت کامل Rate-Limit کارگزاری و بدون ۱ms تاخیر اضافی) شلیک می‌شود.
3. **جمع‌آوری مرتب نتایج پس از پایان Burst:**
   - پس از شلیک آخرین درخواست، ترد اصلی روی `join()` تردهای فعال منتظر می‌ماند، سپس `records` را بر اساس `request_index` مرتب کرده و دقیقاً همان `ExecutionReport` و فایل JSONL قبلی را تولید می‌کند.

### تضمین عدم تداخل
- در `mock_server.py` و `verify_e2e.py` چون RTT حدود `1 ms` است، سلات #0 حدود ۳۵۹ میلی‌ثانیه قبل از درخواست بعدی آزاد می‌شود؛ بنابراین تمام ۴ درخواست روی **همان `connection_id` اول** ارسال شده و تمام Assertهای `verify_e2e.py` بدون تغییر پاس می‌شوند!
- ساختار `ExecutionReport`، `BurstRecord` و ایونت‌های `execution_worker.py` کاملاً دست‌نخورده می‌ماند.

---

## ۳. جداسازی پینگ شبکه از زمان صف سرور در `estimated_arrival` و اصلاح `calibrator.py`

- **اولویت:** بحرانی ۳ | **اثر تخمینی:** حذف **±۲۰۰ تا ۴۰۰ ms** خطای کالیبراسیون روز بعد
- **فایل‌های مرتبط:** [scheduler.py](file:///c:/GitHub/oms_scheduler/scheduler.py)، [calibrator.py](file:///c:/GitHub/oms_scheduler/calibrator.py)، [config_manager.py](file:///c:/GitHub/oms_scheduler/config_manager.py)

### مشکل فعلی
1. در [scheduler.py](file:///c:/GitHub/oms_scheduler/scheduler.py#L568) و [calibrator.py](file:///c:/GitHub/oms_scheduler/calibrator.py#L185)، زمان سفر یک‌طرفه پکت برابر `order_rtt / 2` در نظر گرفته می‌شود. در ساعت ۰۸:۴۵ که `order_rtt = 955 ms` عمدتاً ناشی از **صف پردازش هسته OMS** است نه تاخیر شبکه، این فرمول تاخیر شبکه را ~۴۵۰ms تخمین می‌زند و ساعت هدف روز بعد را بیش از حد جلو می‌کشد.
2. در [calibrator.py](file:///c:/GitHub/oms_scheduler/calibrator.py#L88-L105)، هر پاسخ `HTTP 200` (مثل خطاهای ایزی‌تریدر با `"isSuccessful": false` و کد `7002`) که در لیست کوچک `too_early_keywords` نباشد، اشتباهاً `accepted` تشخیص داده می‌شود.

### بهترین ایده بهبود (بدون تداخل)
1. **اندازه‌گیری و ثبت `network_rtt_ms` خالص قبل از شلوغی ۰۸:۴۵:**
   - آخرین ضربان Warmup (در `T - 1.5s` روی کانکشن از پیش بازشده) یک پینگ گرم واقعی بدون Cold Handshake و بدون صف ثبت سفارش به ما می‌دهد (`warm_keepalive_rtt_ms`).
   - علاوه بر آن، از `CurlInfo.CONNECT_TIME_T` (زمان خالص TCP SYN→SYN-ACK) به عنوان مرجع دوم استفاده می‌شود.
   - محاسبه دقیق زمان رسیدن پکت به سرور:
     ```python
     net_rtt = min(warm_keepalive_rtt_ms, rtt_ms) if warm_keepalive_rtt_ms else rtt_ms
     one_way_sec = net_rtt / 2000.0
     estimated_arrival = actual_sent_ntp_epoch + one_way_sec
     ```
   - ثبت فیلدهای تکمیلی در لاگ: `network_rtt_ms`، `server_processing_ms` (`max(0, ttfb_ms - net_rtt)`) و `arrival_estimation_source`.
2. **اصلاح `_classify_response()` با JSON-Aware Parsing:**
   - افزودن یک تابع کمکی `_parse_broker_json_status(response_body)` که در صورت معتبر بودن JSON، کلیدهای رایج کارگزاری‌ها را بررسی می‌کند:
     - اگر `isSuccessful is False` یا `success is False` یا `omsError` غیرخالی باشد:
       - ابتدا پیام خطا (ترکیب `message` و متن/کد `omsError`) را با `rate_limit_keywords` و `too_early_keywords` (تکمیل‌شده با کلیدواژه‌های رایج کارگزاری‌های ایران مثل `"زمان ارسال"`, `"پیش گشایش"`, `"مجاز به ارسال"`, `"هسته معاملات"`) تطبیق می‌دهد.
       - اگر هیچ‌کدام نبود (مثلاً خطای `7002: مانده کاربر کافی نیست`)، برچسب **`other`** (یا `rejected_business`) برمی‌گرداند و دیگر هرگز به اشتباه `accepted` محسوب نمی‌شود!
     - اگر `isSuccessful is True` بود → قطعی `accepted`.
     - اگر کلیدهای بالا در JSON وجود نداشت (مثل `mock_server.py` یا کارگزاری‌های دیگر) → دقیقاً منطق فعلی (`200 <= status_code < 300 -> accepted`) اجرا می‌شود.
3. **استفاده از `network_rtt_ms` در فرمول `recommended_target_epoch` در `calibrator.py`:**
   - در `analyze_log_file()` اگر رکوردها دارای `network_rtt_ms` بودند، `one_way_sec` از میانه `network_rtt_ms` محاسبه می‌شود؛ وگرنه (برای لاگ‌های قدیمی) همان `avg_rtt_ms / 2000.0` استفاده می‌شود.

### تضمین عدم تداخل
- تمام لاگ‌های قدیمی در پوشه `logs/` بدون خطا تحلیل می‌شوند.
- کلاس‌های خروجی `calibrator.py` (`too_early`, `accepted`, `rate_limited`, `other`) برای حفظ سازگاری با `clsMap` در [ui/index.html](file:///c:/GitHub/oms_scheduler/ui/index.html#L1154) ثابت نگه داشته می‌شوند (فقط `rejected_business` در صورت نیاز به `other` نگاشت می‌شود یا به `clsMap` اضافه می‌شود).
- تست‌های `verify_e2e.py` روی `mock_server.py` بدون هیچ تغییری پاس می‌شوند.

---

## ۴. پیش‌گرمایش چندمرحله‌ای (Multi-Stage Keep-Alive Heartbeat) و اعتبارسنجی کانکشن

- **اولویت:** بحرانی ۴ | **اثر تخمینی:** حذف ریسک **+۱۵۰ تا +۴۰۰ ms** (Cold TCP/TLS یا Radio Wakeup)
- **فایل‌های مرتبط:** [scheduler.py](file:///c:/GitHub/oms_scheduler/scheduler.py)، [config_manager.py](file:///c:/GitHub/oms_scheduler/config_manager.py)، [ui/index.html](file:///c:/GitHub/oms_scheduler/ui/index.html)

### مشکل فعلی
در `config.json` مقدار `warmup_url` خالی است (پس `HEAD /` زده می‌شود که `404` می‌دهد) و بین پیش‌گرمایش (`T - 15s`) تا لحظه شلیک (`T - 0s`) **۱۵ ثانیه سکوت مطلق** وجود دارد. این سکوت می‌تواند باعث بسته شدن کانکشن توسط لودبالانسر، افت TCP `cwnd` و ورود رادیوی Wi-Fi یا مودم 4G/5G به حالت Sleep شود.

### بهترین ایده بهبود (بدون تداخل)
1. **زمان‌بندی ضربان‌های پیش‌گرمایش (Keep-Alive Heartbeats):**
   - افزودن تنظیم اختیاری `warmup.keepalive_interval_sec: 5.0` و `warmup.final_heartbeat_lead_sec: 1.5` در `DEFAULT_CONFIG`.
   - الگوریتم خودکار بر اساس `warmup_lead_sec`:
     - **مرحله اول (`T - warmup_lead_sec`):** ایجاد اتصال اولیه (DNS + TCP + TLS) روی همه سلات‌های استخر و ثبت `cold_rtt_ms`.
     - **ضربان‌های میانی (هر ۵ ثانیه، تا زمانی که بیشتر از ۳ ثانیه تا هدف باقی مانده):** زنده نگه داشتن کانکشن و Upstream Pool.
     - **ضربان نهایی (`T - 1.5s`):** یک درخواست سبک نهایی (کاملاً دور از Rate-Limit ۳۵۰ms) برای بیدار نگه داشتن رادیوی شبکه، گرم نگه‌داشتن TCP `cwnd` و ثبت دقیق `warm_keepalive_rtt_ms`.
   - اگر `warmup_lead_sec <= 3.0` باشد (مثل حالت `mock` با ۲ ثانیه)، سیستم هوشمندانه فقط همان ۱ بار پیش‌گرمایش را انجام می‌دهد.
2. **تشخیص و هشدار هوشمند برای Warmup معیوب:**
   - بررسی کد وضعیت و هدر `Connection` در پاسخ Warmup: اگر `status_code == 404` یا `headers.get("connection") == "close"` بود، در لاگ و UI هشدار واضح نمایش داده شود که بهتر است یک `warmup_url` معتبر (مانند آدرس سبک GET مانده/پروفایل با کد `200`) در تنظیمات وارد شود.
   - اضافه کردن راهنمای کوتاه در کنار فیلد `warmup_url` در `ui/index.html`.

### تضمین عدم تداخل
- برای `mock_server.py` (که `warmup_lead_sec = 2.0` است) رفتار ۱۰۰٪ مشابه قبل می‌ماند و هیچ درخواست اضافه‌ای ارسال نمی‌شود.
- ایونت `warmup_done` به `web_ui.py` دقیقاً با کلیدهای قبلی ارسال می‌شود و فقط فیلدهای اختیاری (`warm_keepalive_rtt_ms`, `connection_closed_warning`) به آن اضافه می‌شود.

---

## ۵. توقف هوشمند پس از ثبت موفق سفارش (Early-Stop on Confirmed Success)

- **اولویت:** مهم ۵ | **اثر تخمینی:** حذف ریسک ثبت تکراری سفارش و جلوگیری از Rate-Limit / Ban کارگزاری
- **فایل‌های مرتبط:** [scheduler.py](file:///c:/GitHub/oms_scheduler/scheduler.py)، [config_manager.py](file:///c:/GitHub/oms_scheduler/config_manager.py)، [execution_worker.py](file:///c:/GitHub/oms_scheduler/execution_worker.py)، [ui/index.html](file:///c:/GitHub/oms_scheduler/ui/index.html)

### مشکل فعلی
در اجرای امروز، درخواست #1 با `"isSuccessful": true` ثبت شد، اما برنامه همچنان درخواست‌های #2، #3 و #4 را ارسال کرد (که تنها به دلیل کمبود مانده رد شدند). اگر مانده بیشتری در حساب بود، امکان ثبت سفارش تکراری وجود داشت.

### بهترین ایده بهبود (بدون تداخل)
1. **کلید کانفیگ صریح و ایمن:**
   - افزودن `burst.stop_on_success: true` در `DEFAULT_CONFIG` (با گزینه روشن/خاموش کردن در تنظیمات پیشرفته UI).
   - در `_run_mock()` در [execution_worker.py](file:///c:/GitHub/oms_scheduler/execution_worker.py) و در `action_dry_run_mock()` در [main.py](file:///c:/GitHub/oms_scheduler/main.py) و `verify_e2e.py`، مقدار `run_cfg["burst"]["stop_on_success"] = False` ست می‌شود تا در تست آزمایشی همیشه هر ۴ درخواست جهت آزمایش کالیبراسیون و Rate-Limit اجرا شوند.
2. **سیگنال لغو فوری (`stop_event`):**
   - به محض دریافت پاسخ از هر درخواست، تابع مشترک `is_order_accepted(status_code, body_text, cal_cfg)` اجرا می‌شود.
   - اگر سفارش تایید شده بود، `stop_event.set()` صدا زده می‌شود.
   - ترد زمان‌بند در طول `precise_wait_perf` و پیش از شلیک درخواست بعدی، `stop_event.is_set()` را چک کرده و بلافاصله از حلقه خارج می‌شود (هیچ درخواست اضافه‌ای پس از تایید ارسال نمی‌شود).
3. **گزارش شفاف در نتیجه:**
   - یک فیلد اختیاری `stopped_early_after_index: int | None` در `ExecutionReport` ثبت می‌شود تا در جدول نتایج مشخص باشد که مثلاً درخواست #1 موفق شد و #2..#4 به سلامت کنسل شدند.

### تضمین عدم تداخل
- تست `verify_e2e.py` و حالت `mock` با `stop_on_success=False` همچنان هر ۴ درخواست را می‌فرستند و تمامی Assertها بدون تغییر پاس می‌شوند.
- کاربر در صورت تمایل به ارسال چند سفارش متوالی، می‌تواند از طریق UI این گزینه را خاموش کند.

---

## ۶. تیونینگ لایه `curl_cffi` (IPv4، `TCP_NODELAY`، Pre-configured Handle) + تله‌متری `CurlInfo`

- **اولویت:** متوسط ۶ | **اثر تخمینی:** حذف **۰.۱ تا ۲۵۰ ms** سربار/Fallback + شفافیت ۱۰۰٪ عیب‌یابی شبکه در برابر سرور
- **فایل‌های مرتبط:** [scheduler.py](file:///c:/GitHub/oms_scheduler/scheduler.py)، [config_manager.py](file:///c:/GitHub/oms_scheduler/config_manager.py)

### مشکل فعلی
در [scheduler.py](file:///c:/GitHub/oms_scheduler/scheduler.py#L136-L202)، گزینه‌های `IPRESOLVE_V4`، `TCP_NODELAY`، `TCP_KEEPALIVE` و `DNS_CACHE_TIMEOUT` به `curl_cffi` پاس داده نمی‌شوند، در هر درخواست `set_curl_options` و `c.reset()` مجدد اجرا می‌شود، و هیچ‌کدام از زمان‌سنجی‌های دقیق `CurlInfo` در لاگ ذخیره نمی‌شوند (بنابراین در لاگ واقعی، `connection_reused` همیشه `null` است).

### بهترین ایده بهبود (بدون تداخل)
1. **تنظیمات صریح `curl_options` در `PersistentHTTPClient`:**
   - افزودن کلیدهای اختیاری `client.force_ipv4: true` و `client.tcp_nodelay: true` به `DEFAULT_CONFIG`.
   - هنگام ساخت سشن `curl_cffi`:
     ```python
     curl_opts = {
         CurlOpt.TCP_NODELAY: 1,
         CurlOpt.TCP_KEEPALIVE: 1,
         CurlOpt.TCP_KEEPIDLE: 10,
         CurlOpt.TCP_KEEPINTVL: 5,
         CurlOpt.DNS_CACHE_TIMEOUT: 300,
     }
     if force_ipv4 and not _is_ipv6_literal(order_url):
         curl_opts[CurlOpt.IPRESOLVE] = 1  # CURL_IPRESOLVE_V4
     ```
2. **پیش‌تنظیم کردن درخواست (`PreparedOrderRequest`) پیش از لحظه شلیک:**
   - با توجه به اینکه در تست محلی ما متوجه شدیم `curl_cffi` برای `WRITEDATA` نیاز به حفظ رفرنس `BytesIO` دارد تا توسط GC جمع نشود، امن‌ترین روش بدون ریسک crash در CFFI این است که:
     - از تابع رسمی `curl_cffi.requests.utils.set_curl_options(...)` دقیقاً ۱ بار در `T - 1.0s` (پس از پایان Warmup و پیش از ورود به busy-wait) استفاده کنیم و رفرنس `(req, body_buf, hdr_buf)` را در طول اجرای `c.perform()` زنده نگه داریم.
     - در لحظه صفر، تنها `c.perform()` صدا زده شود؛ بلافاصله پیش از `c.reset()`، تمام متریک‌های `CurlInfo` خوانده شوند.
     - برای `httpx` یا در صورت هرگونه تغییر API در نسخه‌های آینده `curl_cffi`، به صورت خودکار به `Session.request()` قبلی fallback کند.
3. **ثبت تله‌متری میکروثانیه‌ای در `HTTPResponseData` و `BurstRecord`:**
   - فیلدهای جدید افزایشی در لاگ JSONL:
     - `dns_ms` (`NAMELOOKUP_TIME_T / 1000`)
     - `connect_ms` (`CONNECT_TIME_T / 1000`)
     - `tls_ms` (`max(0, APPCONNECT_TIME_T - CONNECT_TIME_T) / 1000`)
     - `pretransfer_ms` (`PRETRANSFER_TIME_T / 1000`)
     - `ttfb_ms` (`STARTTRANSFER_TIME_T / 1000`)
     - `num_connects` (`NUM_CONNECTS`)
     - `http_version` (`HTTP_VERSION`)
   - **تکمیل `connection_reused` برای سرورهای واقعی:** اگر سرور هدر `x-connection-reused` فرستاد (مثل `mock_server.py`) از آن استفاده می‌شود؛ وگرنه `connection_reused = (num_connects == 0)` ست می‌شود! به این ترتیب در اجرای واقعی با قطعیت می‌دانید آیا کانکشن واقعاً Reuse شده است یا خیر.

### تضمین عدم تداخل
- `httpx` به عنوان Backend جایگزین دقیقاً به همان شکل قبلی کار می‌کند (فیلدهای `CurlInfo` در آن `None` می‌مانند).
- وجود `try/except` در خواندن `CurlInfo` و پیش‌تنظیم Handle، پروژه را در برابر آپدیت‌های آتی `curl_cffi` کاملاً ایمن نگه می‌دارد.

---

## ۷. بهینه‌سازی سطح سیستم‌عامل (اولویت ویندوز + GC) و کاهش نویز داشبورد وب

- **اولویت:** متوسط ۷ | **اثر تخمینی:** حذف **۵ تا ۵۰ ms** مکث ناگهانی (Jitter) در لحظه شلیک
- **فایل‌های مرتبط:** [clock_sync.py](file:///c:/GitHub/oms_scheduler/clock_sync.py)، [scheduler.py](file:///c:/GitHub/oms_scheduler/scheduler.py)، [web_ui.py](file:///c:/GitHub/oms_scheduler/web_ui.py)، [ui/index.html](file:///c:/GitHub/oms_scheduler/ui/index.html)

### مشکل فعلی
1. پروسه `execution_worker.py` با اولویت عادی (`NORMAL`) اجرا می‌شود و ممکن است درست در لحظه `08:44:59.950` توسط تسک‌های پس‌زمینه ویندوز (مثل Windows Defender) دچار Context-Switch شود.
2. Garbage Collector پایتون می‌تواند درست در لحظه بحرانی مکث چند میلی‌ثانیه‌ای ایجاد کند.
3. داشبورد وب در [ui/index.html](file:///c:/GitHub/oms_scheduler/ui/index.html#L1184-L1188) هر `600 ms` به `/api/state` درخواست می‌زند و [web_ui.py](file:///c:/GitHub/oms_scheduler/web_ui.py#L641-L658) در هر بار `config.json` را از دیسک خوانده و پارس می‌کند.
4. تاریخ انقضای توکن JWT (`exp`) پیش از آماده‌باش چک نمی‌شود.

### بهترین ایده بهبود (بدون تداخل)
1. **Context Manager `HighPriorityExecution` در [clock_sync.py](file:///c:/GitHub/oms_scheduler/clock_sync.py):**
   - مشابه `HighResolutionTimer` و `PreventSystemSleep` پیاده‌سازی شود:
     - در `__enter__` (فقط روی `win32`): خواندن اولویت فعلی پروسه و ترد، سپس تنظیم `HIGH_PRIORITY_CLASS (0x00000080)` (بدون نیاز به دسترسی Administrator) و `THREAD_PRIORITY_HIGHEST (2)`.
     - در `__exit__`: بازگردانی دقیق اولویت‌های قبلی.
   - در [scheduler.py](file:///c:/GitHub/oms_scheduler/scheduler.py#L418) کنار `PreventSystemSleep()` و `HighResolutionTimer(1)` اضافه شود.
2. **Context Manager `PauseGC` در پنجره نهایی شلیک:**
   - در `T - 1.2s` (پس از پایان آخرین Warmup و پیش از ورود به busy-wait): یک بار `gc.collect()` اجرا شده و سپس `gc.disable()` شود؛ در بلوک `finally` پس از اتمام حلقه Burst مجدداً `gc.enable()` شود.
3. **کش کردن `config.json` بر اساس `mtime` در [web_ui.py](file:///c:/GitHub/oms_scheduler/web_ui.py):**
   - یک کش ساده `(mtime_ns, size, parsed_dict)` برای `load_config` در `web_ui.py` باعث می‌شود پولینگ `/api/state` هیچ I/O دیسک و JSON parsing تکراری ایجاد نکند.
4. **آرام کردن پولینگ UI در ۵ ثانیه پایانی (`armed`):**
   - در [ui/index.html](file:///c:/GitHub/oms_scheduler/ui/index.html#L1184-L1188)، زمانی که `job.stage === "armed"` و کمتر از `5` ثانیه تا `target_epoch` باقی مانده است، ارسال درخواست `/api/state` تا `0.5s` بعد از `target_epoch` متوقف شود (چون تایمر UI لوکال است و بلافاصله بعد از شلیک، نتیجه را دریافت می‌کند).
5. **چک غیرمسدودکننده انقضای توکن JWT (Bonus Safety):**
   - افزودن تابع `_check_jwt_expiry(headers, target_epoch)` که بدون وابستگی اضافه (صرفاً `base64.urlsafe_b64decode` بخش دوم JWT) زمان `exp` را می‌خواند و در `/api/state` و مودال تایید `openLiveConfirm()` هشدار می‌دهد اگر توکن پیش از ساعت هدف منقضی می‌شود.

### تضمین عدم تداخل
- تمام Context Managerها دارای مدیریت خطای `OSError` هستند؛ اگر سیستم‌عامل اجازه تغییر اولویت نداد یا روی لینوکس اجرا شد، بدون خطا ادامه می‌دهد.
- تجربه کاربری در UI کاملاً مشابه قبل باقی می‌ماند (حتی روان‌تر می‌شود) و `Start_OMS.bat` و CLI هیچ تغییر رفتاری نخواهند داشت.

---

## نقشه راه پیشنهادی پیاده‌سازی (فازبندی ایمن)

برای اعمال بدون ریسک و تست‌پذیر، پیاده‌سازی در ۳ فاز کوتاه پیشنهاد می‌شود:

| فاز | موارد شامل‌شده | فایل‌های درگیر | نحوه تایید (Verification) |
| :--- | :--- | :--- | :--- |
| **فاز ۱ (بیشترین بازده فوری)** | مورد ۱ (NTP Min-Delay + `perf_counter` Anchor) + مورد ۴ (Multi-Stage Warmup) + مورد ۶ (تنظیمات `curl_cffi` و تله‌متری `CurlInfo`) | `config_manager.py`, `clock_sync.py`, `scheduler.py` | اجرای `verify_e2e.py` + بررسی ثبت `connect_ms`, `ttfb_ms`, `num_connects == 0` در لاگ |
| **فاز ۲ (رفع گلوگاه ۰۸:۴۵)** | مورد ۲ (Time-Paced Non-Blocking Pool) + مورد ۳ (اصلاح `estimated_arrival` و `calibrator.py`) + مورد ۵ (`stop_on_success`) | `scheduler.py`, `calibrator.py`, `execution_worker.py`, `config_manager.py` | تست جدید با Mock OMS دارای تاخیر مصنوعی `800ms` (تایید ارسال درخواست ۲ بدون تاخیر) + تست پاسخ `HTTP 200` با `isSuccessful: false` + پاس شدن `verify_e2e.py` |
| **فاز ۳ (پایداری و حذف Jitter)** | مورد ۷ (`HighPriorityExecution` + `PauseGC` + کش کانفیگ در `web_ui.py` + کاهش پولینگ `ui/index.html` + چک انقضای JWT) | `clock_sync.py`, `scheduler.py`, `web_ui.py`, `ui/index.html` | اجرای `verify_e2e.py` + تست دستی داشبورد وب و بررسی عدم خطا در حالت `mock` و `live` |
