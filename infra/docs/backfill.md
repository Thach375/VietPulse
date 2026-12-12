# Thu dữ liệu quá khứ (backfill)

Dành cho Thái và Đạt. Công cụ `crawlers/backfill.py` lấy bài báo cũ kèm bình luận của VnExpress và Tuổi Trẻ, ghi ra file trên máy mình. **Không cần bật cụm.** Chạy được trên Windows ban ngày, sau đó Thái nạp file vào cụm vào buổi tối.

## Chia việc

| Người | Trang | Lệnh |
| --- | --- | --- |
| Thái | VnExpress | `--site vnexpress` |
| Đạt | Tuổi Trẻ | `--site tuoitre` |

- Giới hạn tốc độ tính theo từng trang, không theo máy: mỗi trang chỉ nên do **một** máy quét. Hai máy cùng quét một trang là lách giới hạn của họ, không được làm.
- VOZ không có trong công cụ này: từ 12/12/2026 VOZ chặn bot bằng thử thách Cloudflare, và nhóm không vượt chặn.

## Cài đặt

### Windows (PowerShell)

Cần Python 3.11 trở lên (python.org, nhớ tick "Add python.exe to PATH") và bản sao repo.

```powershell
cd D:\VietPulse            # thư mục repo
py -m venv .venv
.venv\Scripts\Activate.ps1
pip install requests beautifulsoup4
```

PowerShell báo lỗi "running scripts is disabled" thì chạy một lần: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`.

### Linux

```bash
cd ~/Project/BigData2026.1/VietPulse
python3 -m venv .venv && . .venv/bin/activate
pip install requests beautifulsoup4
```

## Chạy

Luôn chạy từ thư mục gốc repo. Ví dụ lấy 30 ngày gần nhất:

```bash
python -m crawlers.backfill crawl --site vnexpress --since 2026-11-13 --until 2026-12-12 --out backfill
```

- VnExpress đi từng ngày, mới nhất trước. Tuổi Trẻ đi từng trang danh sách của mỗi chuyên mục (`/timeline/{mã chuyên mục}/trang-N.htm`), mới nhất trước, tới khi gặp bài cũ hơn `--since`. Nếu một trang trả về giống hệt trang trước thì công cụ dừng chuyên mục đó, không quét tiếp vô ích.
- Bản trước ngày 12/12/2026 phân trang Tuổi Trẻ sai: trang nào cũng là trang đầu, nên in ra hàng trăm dòng `0 bản ghi`. Cần lấy code mới (`git pull`) trước khi chạy lại. Các file cũ dạng `thoi-su-p0001.jsonl` không cần xóa: file mới đặt tên `thoi-su-t0001.jsonl` nên không đè lên nhau, và vài bài cũ đã thu được vẫn dùng được.
- Đang chạy có thể **dừng bất cứ lúc nào** (Ctrl+C, tắt máy, rớt mạng). Chạy lại đúng lệnh cũ, công cụ bỏ qua phần đã xong và làm tiếp. Phần đang dở nằm trong file `.part` và sẽ được làm lại.
- Mỗi request tới cùng một host cách nhau ít nhất 3 giây. Không hạ `--interval` dưới 3.
- Gặp `DỪNG: ... HTTP 403/429` nghĩa là trang đang chặn: để vài giờ rồi chạy lại, không đổi IP hay User-Agent.
- Xem đã thu được bao nhiêu: `python -m crawlers.backfill stats --out backfill`.

Đã đo ngày 12/12/2026: VnExpress ngày 10–11/12 cho 1.741 bản ghi (243 bài, 1.498 bình luận) trong 13 phút, tức khoảng 6–7 phút mỗi ngày; 30 ngày khoảng 3–4 giờ. Tuổi Trẻ: đo sơ bộ cùng ngày, khoảng 6–7 giây mỗi bài kể cả bình luận, một ngày khoảng 150 bài, tức khoảng 15–20 phút mỗi ngày; 30 ngày khoảng 8–10 giờ, chạy được qua vài buổi nhờ chạy tiếp được sau khi dừng.

## Gửi file cho Thái

Nén cả thư mục `backfill/<trang>` (chỉ các file `.jsonl`, bỏ `.part`) rồi gửi qua Drive. Thái giải nén vào cùng một thư mục, ví dụ `~/backfill/vnexpress` và `~/backfill/tuoitre`.

## Nạp vào cụm (Thái, buổi tối khi cụm chạy)

```bash
DISABLE_HTTP2=true kubectl -n processing get sparkapplication raw-ingest   # phải RUNNING
PYTHON=~/.venvs/vietpulse/bin/python bash infra/scripts/push-backfill.sh ~/backfill
```

- Script kiểm tra hợp lệ, bỏ bản trùng, nạp vào `raw.backfill` và in số bản ghi topic nhận thêm.
- `raw.backfill` chỉ giữ 2 ngày: script từ chối chạy nếu `raw-ingest` không RUNNING.
- Nạp lại cùng file không sinh trùng trong kết quả: batch giữ một bản cho mỗi `document_id`.
- Sau khoảng 10 phút dữ liệu có trên HDFS; batch kế tiếp (01:00, hoặc chạy tay theo processing-runbook) sẽ dùng nó.
