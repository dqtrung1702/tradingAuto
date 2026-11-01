# Thiết kế giao dịch giả lập cục bộ dùng giá từ MT5

**Trạng thái:** Bản nháp chờ bạn duyệt

**Ngày:** 2026-10-26

## 1. Mục đích

Bổ sung chức năng giao dịch giả lập (paper trading) cục bộ vào RadarTrading.
MetaTrader 5 (MT5) chỉ cung cấp giá thị trường và thông tin sản phẩm. Ứng dụng
tự mô phỏng lệnh, vị thế, số dư, lãi/lỗ và cách xử lý Stop Loss/Take Profit.
Ứng dụng tuyệt đối không gửi lệnh đến broker hoặc đọc số dư/vị thế của tài khoản
thật.

Mục đích sử dụng là một người giao dịch mô phỏng trên ứng dụng web hiện tại,
ngay trên máy tính Windows đang chạy terminal MT5. Ứng dụng và luồng giá chỉ
hoạt động khi máy tính và ứng dụng đang chạy.

## 2. Bối cảnh dự án hiện tại

- `app/main.py` cung cấp ứng dụng FastAPI, giao diện biểu đồ nhúng, API ảnh chụp
  phân tích và vùng thanh khoản, cùng tác vụ khởi động nạp dữ liệu từ MT5.
- `app/ingestion.py` khởi tạo MT5, lấy tick và hiện tại rút gọn tick thành các
  giá trị cực trị theo từng giây trước khi lưu để phân tích.
- Ứng dụng hiện chưa có API đặt lệnh giả lập hoặc kho lưu vị thế bền vững.
- `app/config.py` hiện mặc định máy chủ web lắng nghe tại `0.0.0.0` và có mã
  truy cập Telegram mặc định. Cây làm việc đã có chỉnh sửa từ trước trong
  `app/main.py` và `logs/app.log`; khi triển khai phải giữ nguyên các chỉnh sửa
  đó.
- Qua kiểm tra kho mã, chưa tìm thấy tệp kiểm thử của dự án.

Biểu đồ, phân tích vùng giá, lịch sử parquet và hành vi CLI hiện tại phải tiếp
tục hoạt động.

## 3. Yêu cầu đã thống nhất

1. **Chỉ giao dịch giả lập.** Mở lệnh, đóng lệnh và xử lý SL/TP chỉ cập nhật
   trạng thái mô phỏng. Không dùng API giao dịch của MT5.
2. **Nguồn giá.** Dùng tick thô Bid/Ask từ MT5. Không dùng dữ liệu parquet đã
   gộp theo giây để quyết định giá khớp lệnh hoặc sự kiện SL/TP.
3. **Thao tác giao dịch.** Hỗ trợ lệnh thị trường Mua/Bán, đóng vị thế thủ công
   và chọn mã giao dịch (symbol) từ MT5. Mặc định chọn XAUUSDm và duy trì theo
   dõi mã đang chọn để có báo giá mới khi đặt lệnh. Không bao gồm lệnh chờ hoặc
   tự động chạy chiến lược.
4. **Thông tin lệnh.** Khi mở vị thế, bắt buộc nhập khối lượng (lot), mức Cắt
   lỗ (Stop Loss) và Chốt lời (Take Profit). Hiển thị bản xem trước đầy đủ để
   xác nhận trước khi chấp nhận lệnh.
5. **Tài khoản ảo.** Vốn ban đầu là 500 USD, đòn bẩy 1:200. Lưu tài khoản và
   lịch sử giao dịch qua các lần khởi động lại ứng dụng.
6. **Khôi phục sau thời gian ngừng.** Khi khởi động, lấy và phát lại tick lịch
   sử MT5 kể từ tick cuối đã xử lý để mô phỏng theo đúng thứ tự các sự kiện
   SL/TP xảy ra trong lúc app dừng.
7. **Chỉ truy cập cục bộ.** Trong phạm vi này, ứng dụng web không được truy cập
   từ máy tính khác hoặc Internet công cộng.
8. **Ranh giới an toàn.** Bộ kết nối MT5 chỉ được đọc báo giá và thông tin hợp
   đồng của mã giao dịch. Không được đọc số dư/vị thế tài khoản thật hoặc gọi
   API đặt lệnh của broker.

## 4. Kiến trúc đề xuất

Thêm một dịch vụ giao dịch giả lập vào phần máy chủ FastAPI hiện tại và dùng chung
vòng đời kết nối MT5 với luồng nạp dữ liệu hiện có. Cách này tránh có nhiều
vòng `initialize`/`shutdown` MT5 riêng biệt, đồng thời tách mô phỏng lệnh khỏi
nạp và phân tích dữ liệu thị trường.

### Các thành phần

- **Bộ kết nối dữ liệu thị trường MT5:** Quản lý khởi tạo MT5 và kết nối lại;
  liệt kê mã giao dịch, đọc thông tin sản phẩm và cung cấp tick thô đúng thứ tự
  cho các mã được yêu cầu. Bộ kết nối không có phương thức đặt lệnh hoặc đọc
  trạng thái tài khoản.
- **Bộ xử lý giao dịch giả lập:** Áp dụng quy tắc kiểm tra lệnh, khớp theo phía
  giá chào mua/bán, lãi/lỗ, ký quỹ và SL/TP cho các vị thế ảo.
- **Kho dữ liệu SQLite:** Dùng giao dịch cơ sở dữ liệu để lưu tài khoản ảo, vị
  thế đang mở, giao dịch đã đóng và mốc khôi phục tick theo từng mã. Kho này
  tách biệt với dữ liệu phân tích parquet.
- **Các điểm cuối API giao dịch FastAPI:** Trả về trạng thái tài khoản/luồng
  giá/vị thế/lịch sử và nhận yêu cầu mở/đóng lệnh mô phỏng. Giữ nguyên các
  điểm cuối phân tích hiện có.
- **Giao diện web hiện tại:** Giữ biểu đồ hiện tại và thêm bảng giao dịch giả
  lập, sử dụng các API cùng nguồn.

### Luồng dữ liệu

1. Phần máy chủ khởi chạy một vòng đời dữ liệu thị trường MT5 dùng chung.
2. Tick thô của mã cấu hình/mặc định, mã đang chọn trong bảng giao dịch và các
   mã có vị thế đang mở được chuyển theo thứ tự thời gian đến bộ xử lý mô
   phỏng. Việc gộp parquet theo giây hiện tại vẫn tiếp tục cho phân tích.
3. Sau khi xử lý, bộ xử lý lưu mốc tick mới nhất. Khi khôi phục, tick trùng
   được loại bỏ, kể cả phần dữ liệu chồng lấn quanh mốc đó.
4. Người dùng gửi lệnh thị trường từ giao diện. Phần máy chủ kiểm tra lại mã giao
   dịch, bước khối lượng, độ mới của báo giá, ký quỹ và hướng SL/TP trước khi
   ghi vị thế ảo.
5. Mỗi tick đến sẽ cập nhật lãi/lỗ chưa thực hiện và kiểm tra SL/TP. Vị thế
   đóng cùng lãi/lỗ đã thực hiện được ghi nguyên tử vào SQLite.
6. Khi khởi động lại, bộ xử lý phát lại tick lịch sử theo lô có giới hạn và đúng
   thứ tự trước khi báo khôi phục hoàn tất. Nếu thiếu dữ liệu lịch sử cần thiết,
   bộ xử lý giữ nguyên vị thế bị ảnh hưởng, đánh dấu trạng thái khôi phục chưa
   được xác minh, báo lỗi và tạm ngừng mở vị thế mới cho đến khi xử lý được.

## 5. Quy tắc mô phỏng

- Lệnh thị trường Mua mở tại Ask; lệnh thị trường Bán mở tại Bid.
- Vị thế Mua được định giá và đóng theo Bid. Vị thế Bán được định giá và đóng
  theo Ask.
- Với lệnh Mua, SL phải thấp hơn giá vào và TP phải cao hơn giá vào. Với lệnh
  Bán, SL phải cao hơn giá vào và TP phải thấp hơn giá vào.
- Kiểm tra khối lượng lot theo giá trị tối thiểu, tối đa và bước khối lượng
  của mã giao dịch. Kiểm tra giá theo bước giá (tick size) và số chữ số thập
  phân của mã.
- Tính lãi/lỗ đã thực hiện và chưa thực hiện từ vị thế ảo cùng thông tin hợp
  đồng được hỗ trợ của mã giao dịch; tính ký quỹ theo đòn bẩy ảo 1:200. Không
  dùng số dư, đòn bẩy hoặc dữ liệu vị thế của tài khoản thật.
- Từ chối mở lệnh nếu ký quỹ yêu cầu lớn hơn ký quỹ khả dụng của tài khoản ảo.
  Phiên bản đầu không thanh lý cưỡng bức khi bị gọi ký quỹ (margin call), cũng
  không mô phỏng hoa hồng, phí qua đêm (swap) hoặc phí tài chính; giao diện
  phải ghi rõ lãi/lỗ chưa trừ các khoản phí đó.
- Kiểm tra mức bảo vệ trên giá có thể dùng để đóng ở mỗi tick thô: Bid cho vị
  thế Mua và Ask cho vị thế Bán.
- Nếu giá nhảy qua mức bảo vệ, mô phỏng khớp tại báo giá có thể giao dịch đầu
  tiên quan sát được sau cú nhảy, không phải tại mức SL/TP đã đặt.
- Nếu không có thông tin hợp đồng của mã hoặc tỷ giá quy đổi cần thiết, vô hiệu
  hóa việc đặt lệnh giả lập trên mã đó và giải thích lý do, thay vì hiển thị
  lãi/lỗ hoặc ký quỹ USD sai lệch.
- Khi MT5 mất kết nối hoặc báo giá mới nhất đã cũ quá năm giây, vô hiệu hóa mở
  lệnh mới và hiển thị luồng giá đã cũ. Vị thế hiện tại vẫn được lưu và tiếp
  tục kiểm tra khi tick chạy lại.

## 6. Hành vi API và giao diện

Bổ sung các API cùng nguồn để cung cấp:

- trạng thái luồng giá và danh sách mã giao dịch;
- thông tin tài khoản ảo (số dư, giá trị tài khoản, ký quỹ đã dùng/còn lại, đòn
  bẩy);
- vị thế đang mở và lịch sử giao dịch đã đóng;
- mở vị thế giả lập theo lệnh thị trường Mua/Bán;
- đóng vị thế giả lập thủ công.

Giao diện web hiển thị trạng thái kết nối/độ mới của báo giá, mã giao dịch được
chọn, lot, SL, TP và bản xem trước để xác nhận trước khi mở lệnh. Giao diện
cũng hiển thị chỉ số tài khoản, vị thế mở kèm lãi/lỗ trực tiếp và thao tác đóng,
cùng lịch sử giao dịch với lý do thoát (thủ công, SL hoặc TP). API bắt buộc
phải tự kiểm tra dữ liệu và trả lỗi rõ ràng; chỉ ẩn lựa chọn không hợp lệ trên
giao diện là chưa đủ.

Dùng địa chỉ vòng lặp nội bộ (`127.0.0.1`) và yêu cầu cùng nguồn. Cho đến khi
có thiết kế truy cập từ xa kèm xác thực riêng được duyệt, ứng dụng giao dịch
giả lập phải từ chối các địa chỉ lắng nghe không phải địa chỉ vòng lặp nội bộ.

## 7. Cấu hình và bảo mật

- Không đưa thông tin đăng nhập MT5 vào biểu mẫu web. Phiên terminal hiện tại
  chỉ làm nguồn dữ liệu thị trường; loại tài khoản đang đăng nhập không ảnh
  hưởng đến tài khoản ảo.
- Xóa mã truy cập Telegram đang được ghi mặc định trong mã nguồn và chỉ đọc mã
  này từ biến môi trường. Người dùng cần đổi mã đã bị lộ trước khi tiếp tục sử
  dụng thông báo Telegram.
- Giới hạn CORS cùng nguồn hoặc bỏ CORS nếu yêu cầu cùng nguồn là đủ.
- Không ghi thông tin xác thực, toàn bộ cấu hình môi trường hoặc nội dung lệnh
  nhạy cảm vào nhật ký.
- Tách biệt về cấu trúc bộ giao tiếp dữ liệu thị trường khỏi các phương thức
  giao dịch với broker. Kiểm thử và rà soát phải xác minh thao tác giả lập không
  thể gọi API đặt lệnh MT5.

## 8. Xử lý lỗi và khôi phục

- Lỗi khởi tạo MT5, thông tin mã giao dịch, giá cũ và phát lại lịch sử phải hiển
  thị trong API/giao diện, đồng thời được ghi nhật ký kèm thông tin đủ để xử lý.
- Không được coi báo giá hoặc tick lịch sử bị thiếu là khôi phục thành công hoặc
  là lệnh SL chưa bị kích hoạt.
- Không nhận vị thế mới khi quá trình khôi phục luồng giá chưa xong hoặc báo giá
  đã cũ.
- Dùng giao dịch SQLite và xử lý lặp an toàn để kết nối lại hoặc các lô tick
  chồng lấn không ghi trùng thao tác đóng vị thế hay lãi/lỗ đã thực hiện.
- Đóng thủ công cần báo giá mới có thể giao dịch; nếu không có, trả lỗi rõ ràng
  và giữ vị thế mở.

## 9. Kế hoạch kiểm thử

Dùng `unittest` có sẵn trong Python cùng bộ kết nối dữ liệu thị trường giả lập;
kiểm thử không yêu cầu terminal đang chạy hoặc tài khoản broker. Phạm vi gồm:

- phía giá dùng để mở/đóng Mua/Bán, lãi/lỗ đã/chưa thực hiện và ký quỹ;
- độ chính xác lot/giá, hướng SL/TP, thiếu ký quỹ và thông tin mã giao dịch
  không được hỗ trợ;
- kích hoạt SL/TP trên tick có thứ tự, khớp sau khi giá nhảy và hành vi cho cả
  hai phía;
- khôi phục sau khi khởi động lại, loại tick trùng lặp, thiếu lịch sử, luồng giá
  cũ và lỗi đóng thủ công khi không có báo giá mới;
- kiểm tra API và khả năng lưu giữ tài khoản/vị thế/lịch sử;
- kiểm tra đảm bảo không dùng API đặt lệnh MT5 hoặc API đọc trạng thái tài khoản
  thật.

Giữ nguyên hành vi ứng dụng hiện có và chạy bộ kiểm thử mục tiêu cùng kiểm tra
khởi động cơ bản FastAPI cục bộ. Tiêu chí nghiệm thu: biểu đồ và các điểm cuối
API phân tích hiện tại vẫn hoạt động; lệnh ảo chỉ thay đổi trạng thái mô phỏng trong
SQLite; SL/TP và lịch sử vẫn đúng sau khi khởi động lại/phát lại tick; không có
lệnh nào được gửi tới hoặc xuất hiện trong tài khoản MT5.

## 10. Các giả định triển khai cần bạn rà soát

- Phiên bản đầu chỉ cần một tài khoản ảo.
- SL/TP được nhập theo giá tuyệt đối của mã giao dịch, không phải khoảng cách
  pip.
- Lãi/lỗ gộp chưa trừ hoa hồng, phí qua đêm và phí tài chính.
- Phiên bản này không tự thanh lý vị thế ảo khi bị gọi ký quỹ (margin call);
  chỉ từ chối lệnh mới nếu ký quỹ khả dụng không đủ.
- MT5 có thể trả về nhiều mã giao dịch, nhưng chỉ bật các mã có đủ thông tin
  hợp đồng và khả năng quy đổi sang USD.
- Nếu terminal MT5 cục bộ không phát lại được toàn bộ khoảng thời gian ứng dụng
  dừng, tạm ngừng mở lệnh giả lập mới cho đến khi xử lý được phần lịch sử thiếu.
