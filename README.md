# zero-copy-ipc-bench (Windows-only)

بنچمارکِ صادقانه‌ی IPC ویندوز: مسیر کلاسیک کرنل (Named Pipe) و رینگ حافظه‌ی اشتراکی
در برابر منطقِ **پوینتر یکبارمصرفِ CellOS** (section + map-on-read + unmap).

## اجرا
```pwsh
cargo test --release -- --test-threads=1   # اول تست‌های واحد
cargo build --release
.\target\release\zero-copy-ipc-bench.exe --profile quick --out results
# پروفایل کامل (سنگین‌تر): --profile full
# فقط بعضی مکانیزم‌ها: --mechs pipe,zc,shm