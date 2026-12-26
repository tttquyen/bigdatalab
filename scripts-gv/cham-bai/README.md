# Chấm tự động bài thực hành CT482 (dành cho giảng viên)

Chấm **phần nộp trên GitHub** của mọi sinh viên đã thêm GV làm collaborator. Phần báo cáo (ảnh chụp, giải thích, câu hỏi kiểm tra) vẫn chấm theo tệp nộp trên LMS; bảng kết quả có sẵn cột `Điểm báo cáo (GV)`.

| Buổi | Kiểm tra tự động | Điểm mặc định |
|---|---|---|
| 0 | GV truy cập được repo; repo Private; tên `ct482-<MSSV>` (chấp nhận `_`, không phân biệt hoa thường); có `src/lab00/thong-tin.txt`; nội dung ghi đúng MSSV, đã thay `<...>` | 5 / 10 |
| 1 | Đã push `src/lab01`; liệt kê tệp bài tập mở rộng để GV xem | chỉ ghi nhận |
| 2 | **Chạy thật** mã của sinh viên trên dữ liệu 5 triệu dòng (seed 42) và so với đáp án: WordCount ra đúng 14 khoá; Combiner giữ nguyên kết quả, `Combine input records` > 0; FirstLetterPartitioner đưa khu vực về reducer 0, danh mục về reducer 1; Streaming doanh thu khớp 7 danh mục; join đủ 500 dòng, `KHONG_RO` = 0, tổng giao dịch và doanh thu khớp | 4 / 10 |

Trọng số và hạn nộp sửa trong `cham-bai.toml`. Mỗi sinh viên còn có ngày commit, **giờ push thật** (lấy từ GitHub, vì ngày commit do máy sinh viên ghi nên sửa được), số commit, cờ trễ hạn và cờ trùng MSSV.

## Chạy trong codespace của GV (repo `bigdatalab`)

Cần image `bigdata-lab:2026.10` (đã có), `data/` 5 triệu dòng (`lab data 5000000` nếu chưa có), `gh`, và khoảng 3 GB RAM trống. Tắt các dịch vụ bổ sung trước khi chạy (`lab stop-extras`).

```bash
cd scripts-gv/cham-bai
unset GITHUB_TOKEN && gh auth login        # token mặc định của codespace không đọc được repo sinh viên
pip install --user openpyxl                # để xuất .xlsx (không có thì chỉ xuất .csv)
python3 cham_bai.py dong-bo --nhan-loi-moi # nhận lời mời có chữ "ct482", clone/cập nhật mọi repo vào bai-nop/
python3 cham_bai.py cham --buoi 0 1 2 --gio-push
```

Kết quả nằm trong `ket-qua/`:

- `buoiN.csv` (UTF-8 có BOM) và `buoiN.xlsx`: ✓/✗ theo từng mục, điểm tự động, giờ commit/push, ghi chú lỗi.
- `phan-hoi-buoiN/<MSSV>.md`: phản hồi riêng cho từng sinh viên.
- `buoi2-chay/<MSSV>/`: log từng bước khi chạy mã của sinh viên, dùng để tra cứu khi sinh viên khiếu nại.

`bai-nop/` và `ket-qua/` chứa dữ liệu sinh viên và đã nằm trong `.gitignore`, **không commit**. Máy 2 nhân chấm Buổi 2 mất khoảng 40–60 giây mỗi bài; máy nhiều nhân thì tăng `so_luong_song_song`.

## Sao lưu kết quả trước khi xoá codespace

`scripts-gv/cham-bai/ket-qua/` (bảng điểm, phản hồi, log chấm) bị `.gitignore` bỏ qua nên GitHub báo *No changes* dù chưa được lưu ở đâu khác. Xoá codespace là mất. Sau **mỗi lần chấm**:

<!-- shell: Terminal codespace (giảng viên, ở thư mục gốc của repo) -->
```bash
tar czf data/ket-qua-ct482.tar.gz -C scripts-gv/cham-bai ket-qua
tar tzf data/ket-qua-ct482.tar.gz | head
```

Trong Explorer, bấm chuột phải vào `data/ket-qua-ct482.tar.gz` → **Download**, mở thử trên máy, rồi mới xoá codespace. `bai-nop/` không cần sao lưu vì tải lại được từ repo sinh viên bằng `cham_bai.py dong-bo`.

> ⚠️ Không commit tệp này: repo `bigdatalab` là Public, điểm sinh viên sẽ bị lộ. *Export changes to a branch* cũng không lấy được `ket-qua/`.

> 💡 Khi hết quota lưu trữ, codespace bị khoá đến kỳ sau nhưng dữ liệu vẫn còn. Chờ reset, tải `ket-qua/` về rồi mới xoá.

## An toàn

- Mã của sinh viên chỉ chạy trong container `bigdata-lab` dùng một lần: không mạng (`--network none`), giới hạn RAM/CPU/số tiến trình, mỗi bước có giới hạn thời gian (vòng lặp vô hạn bị cắt và ghi `✗`).
- Token chỉ được truyền qua biến môi trường của từng lệnh `git` hoặc API, không ghi ra tệp. Bộ chấm bỏ qua mọi `credential.helper` toàn cục, ví dụ `store --file ...`.

## Đã kiểm chứng (05/12/2026)

- Bản mẫu trong `huong-dan/buoi2.md` đạt đủ 5/5 mục.
- 6 bài lỗi cố ý đều bị bắt đúng mục: WordCount sai cú pháp, Combiner không được gắn, Partitioner trả về 0, bỏ chiết khấu khi tính doanh thu, join lấy sai cột `product_id`, reducer lặp vô hạn.
- Đáp án tính lại từ dữ liệu khớp từng chữ số với kết quả mẫu trong bài: 7 danh mục, tổng 170 192 230 185 950.

**Giới hạn:** Bộ chấm chạy Hadoop ở chế độ local, nên không kiểm tra được cấu hình riêng của cluster (ví dụ `KeyFieldBasedPartitioner` trong lệnh Streaming). Những phần đó thuộc log trong báo cáo. Mã Buổi 2 có sẵn trong bài, nên điểm tự động xác nhận sinh viên *đã làm và chạy đúng*, không đánh giá phần hiểu bài.
