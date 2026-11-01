# Chọn symbol MT5 dùng chung cho giao dịch và phân tích

**Trạng thái:** Đã duyệt

## Mục đích

Người dùng chọn một symbol từ danh sách thực tế của terminal MT5; giao dịch
paper, biểu đồ và phân tích trên giao diện đều phải theo symbol đó. Khắc phục
việc không tải/chọn được symbol khi cấu hình mặc định khác tên broker hoặc
broker dùng hậu tố/chữ hoa-thường khác.

## Bối cảnh và phát hiện

- `MT5Feed.list_symbols()` hiện gọi `ensure_ready(settings.symbol)` trước khi
  liệt kê, nên một symbol mặc định không tồn tại có thể chặn cả danh sách.
- Luồng kết nối chuẩn hóa tên symbol thành chữ hoa trước khi gọi MT5; việc này
  có thể làm sai tên có phân biệt hoa-thường hoặc hậu tố của broker.
- Dropdown hiện tại đổi symbol cho paper trading; `/api/snapshot` và
  `/api/liquidity-pools` vẫn phân tích `settings.symbol`.
- Dịch vụ market-data và API paper hiện đã dùng chung phiên MT5; vị thế đang
  mở phải tiếp tục được theo dõi dù người dùng đổi symbol đang xem.

## Mục tiêu

- Liệt kê symbol trực tiếp từ MT5 mà không yêu cầu symbol mặc định phải hợp lệ.
- Dùng tên symbol canonical do MT5 trả về cho chọn symbol, báo giá và giao dịch.
- Duy trì một lựa chọn chung phía server cho dropdown, snapshot/biểu đồ,
  liquidity analysis, preview và lệnh paper mới.
- Nếu symbol cấu hình không có trong danh sách, chọn symbol được hỗ trợ đầu
  tiên; nếu MT5 không trả về danh sách hoặc không có symbol hỗ trợ, hiển thị
  lỗi rõ ràng và không giả vờ chọn thành công.
- Khi đổi lựa chọn, chỉ đổi symbol đang xem và giao dịch mới; vẫn giữ watchlist
  của vị thế đang mở và các symbol chuyển đổi tiền tệ cần thiết.

## Không thuộc phạm vi

- Không gửi lệnh thật hoặc đọc số dư/vị thế tài khoản MT5.
- Không đổi dữ liệu/lịch sử phân tích hiện có; phân tích dùng dữ liệu parquet
  của đúng symbol được chọn.
- Không thêm multi-user, quyền truy cập từ Internet, hoặc nhiều symbol chart
  đồng thời.

## Các cách đã cân nhắc

1. **State symbol tập trung phía server — được chọn.** Dropdown cập nhật symbol
   hiện tại trên dịch vụ paper; các API phân tích đọc cùng lựa chọn. Đảm bảo
   mọi thành phần trong giao diện local nhất quán, trong khi backend vẫn xác
   thực symbol giao dịch.
2. **Frontend gửi symbol trong từng request.** Hỗ trợ nhiều lựa chọn độc lập
   hơn nhưng mọi request phải truyền đúng symbol và dễ lệch giữa chart với
   paper trading; không phù hợp một giao diện local hiện tại.

## Quyết định và chi tiết triển khai

- Giữ một dropdown symbol trong bảng paper trading và dùng nó làm lựa chọn
  chung. Tên hiển thị/giá trị được lấy từ MT5, giữ nguyên tên broker trả về.
- Danh sách symbol chỉ cần MT5 session sẵn sàng; không cần chọn symbol cấu
  hình trước khi liệt kê. Chuẩn hóa để so khớp không phân biệt hoa-thường,
  nhưng luôn gọi API MT5 bằng tên canonical.
- Khởi tạo symbol theo cấu hình nếu khớp danh sách; nếu không, chọn symbol
  đầu tiên có metadata giao dịch hợp lệ. Không hỗ trợ symbol không hợp lệ cho
  lệnh mới và giải thích lý do trong giao diện.
- Các endpoint snapshot và liquidity pools lấy symbol đang chọn trên server,
  không rơi về symbol cấu hình sau khi người dùng đã chọn.
- Yêu cầu preview/mở lệnh phải khớp symbol đang chọn trên server; preview cũ
  từ trước khi đổi symbol bị từ chối, không được đặt lệnh sang symbol khác.
- Khi đổi symbol, giao diện xóa preview cũ, tải lại chart/phân tích, trạng
  thái giá và danh sách vị thế/lịch sử; lỗi API được hiển thị thay vì bị nuốt.
- Kiểm thử bằng MT5 giả lập với symbol cấu hình không tồn tại, symbol có hậu
  tố/khác hoa-thường, lựa chọn chung cho API phân tích và lệnh, và bảo toàn
  watchlist vị thế đang mở.

## Giới hạn được chấp nhận

Lựa chọn chung là state của một tiến trình server local; thiết kế không nhằm
đồng bộ nhiều người dùng trình duyệt độc lập. Nếu phân tích chưa có parquet
cho symbol được chọn, giao diện hiển thị trạng thái thiếu dữ liệu của symbol
đó, không dùng dữ liệu của symbol khác.
