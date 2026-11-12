# Thiết kế SMC Auto Paper Trading

**Trạng thái:** Đã duyệt

**Ngày:** 2026-10-27

## 1. Mục đích

Thêm chế độ tự động mở paper trade theo một bộ quy tắc SMC tường minh trên
symbol MT5 đang được chọn trong ứng dụng. MT5 chỉ cung cấp dữ liệu thị trường
và metadata symbol; mọi vị thế, sizing, SL/TP và P&L vẫn thuộc tài khoản paper
hiện có. Không gửi lệnh thật sang broker.

## 2. Bối cảnh hiện tại

- `app/main.py` tạo `MT5MarketDataService` và `PaperTradingService` trong cùng
  lifecycle. Dữ liệu tick được chuyển đến `PaperTradingService.process_tick`;
  dịch vụ paper lưu tài khoản/vị thế/lịch sử trong SQLite và tự kiểm tra SL/TP.
- `PaperTradingService` có API preview/mở lệnh thủ công, kiểm tra quote mới,
  metadata symbol, margin và các giới hạn khối lượng. `account_summary()` tính
  equity từ balance và floating P&L.
- Symbol được chọn trên app đã là lựa chọn dùng chung cho paper trading và
  các API phân tích; symbol có vị thế mở tiếp tục được theo dõi khi người dùng
  đổi symbol đang chọn.
- `app/analyzer.py` xây các khung OHLC từ dữ liệu tick và cache parquet. Các
  heuristic/liquidity zones hiện có không thay thế được các định nghĩa FVG,
  Order Block, MSS và displacement trong chiến lược này.
- Paper account hiện hỗ trợ một số MT5 calculation modes và báo giá/metadata
  có thể xác thực. Auto entry phải dùng cùng các kiểm tra đó và dừng rõ ràng
  khi symbol hoặc quy đổi tiền tệ không được hỗ trợ.

## 3. Mục tiêu

1. Tự động mở tối đa một vị thế paper trên toàn tài khoản khi mọi điều kiện
   chiến lược, dữ liệu và risk limit đều hợp lệ.
2. Dùng duy nhất symbol hiện đang được chọn để tìm setup và mở lệnh mới; tiếp
   tục quản lý các vị thế đã mở dù người dùng đổi symbol.
3. Triển khai các quy tắc SMC xác định, chỉ dựa trên nến đã đóng/structure đã
   xác nhận để tránh look-ahead hoặc tín hiệu repaint.
4. Cho phép bật/tạm dừng auto từ app; thể hiện trạng thái, giai đoạn setup và
   lý do không được phép vào lệnh.
5. Bảo toàn tài khoản và chế độ auto qua restart theo lựa chọn của người dùng.
6. Giữ toàn bộ giao dịch trong paper trading và giữ nguyên xử lý SL/TP hiện có.

## 4. Không thuộc phạm vi

- Không gửi, sửa hoặc đóng lệnh trên tài khoản MT5 thật; không đọc số dư/vị
  thế tài khoản broker.
- Không có backtest UI, journal đầy đủ, tối ưu chiến lược, hoặc forward-test
  có báo cáo trong bản đầu. Backtest tối thiểu 100 lệnh và journal là giai
  đoạn sau; bản đầu vẫn phải có unit/integration tests cho rule và risk.
- Không tự động chuyển từ paper sang live.
- Không thay thế các phân tích/chart hiện tại hoặc sử dụng heuristic hiện có
  làm quyết định vào lệnh.
- Không chạy nhiều chiến lược đồng thời hay giữ nhiều vị thế mở.

## 5. Các cách đã cân nhắc

1. **Engine SMC tách biệt, xác định — được chọn.** Engine tiêu thụ nến từ dữ
   liệu tick, giữ trạng thái setup, áp dụng rule và chỉ gọi dịch vụ paper để
   mở lệnh sau khi xác thực. Tách biệt quyết định chiến lược khỏi analyzer và
   paper execution; mỗi điều kiện có thể kiểm thử độc lập.
2. **Tái sử dụng trực tiếp heuristic analyzer hiện có.** Ít thay đổi ban đầu,
   nhưng analyzer hiện không có detector FVG/MSS đủ rõ và các heuristic không
   đảm bảo hành vi checklist. Không phù hợp để tự động tạo lệnh.
3. **Dùng framework backtest/strategy bên ngoài.** Hỗ trợ mở rộng kiểm thử lịch
   sử, nhưng thêm phụ thuộc và tạo nguy cơ khác biệt giữa execution mô phỏng
   trong framework với paper service đang dùng. Chưa cần cho bản đầu khi
   backtest/journal đã được để giai đoạn sau.

## 6. Quy tắc chiến lược đã thống nhất

### 6.1 Khung thời gian và bias

- **H4 là khung bias chính.** Bias tăng được xác định từ cấu trúc HH/HL đã xác
  nhận; bias giảm từ LL/LH đã xác nhận. Nếu H4 không có cấu trúc rõ, không
  tạo entry.
- **D1 chỉ là bối cảnh.** H4 có quyền quyết định hướng và được phép trade ngược
  D1; D1 không khóa entry.
- Dùng dữ liệu H4, D1, 9m và 3m của đúng symbol đã chọn. Chỉ nến đóng được đưa
  vào xác định cấu trúc và tín hiệu.

### 6.2 Setup, retest và xác nhận

- Xác định FVG theo mẫu 3 nến: bullish khi low nến thứ ba cao hơn high nến thứ
  nhất; bearish khi high nến thứ ba thấp hơn low nến thứ nhất.
- Xác định Order Block là nến ngược chiều cuối cùng trước displacement phá
  swing đã xác nhận.
- Displacement trên 3m yêu cầu thân nến (abs(close - open)) >= 1.5 × ATR(14)
  3m và nến đóng vượt swing đã xác nhận theo hướng giao dịch.
- MSS là nến 3m đóng vượt một swing đã xác nhận. Swing phải được xác nhận bằng
  dữ liệu phía sau trước khi được dùng; không dùng pivot chưa xác nhận.
- Khi có OB/FVG 9m hợp lệ cùng hướng H4, chờ giá retest vùng. Sau khi nến retest
  9m đóng, chỉ mở khi có MSS và displacement 3m cùng hướng trên một nến 3m đóng
  muộn hơn thời điểm đóng nến retest. Mở market tại quote mới đầu
  tiên sau khi nến xác nhận đóng.
- Mỗi setup chỉ được dùng một lần. Vô hiệu hóa setup khi bias H4 đổi hoặc nến
  9m đóng xuyên qua mép xa của vùng setup trước khi entry. Setup cũ không được
  mở lệnh lại sau khi đã hết hiệu lực.
- Với OB và FVG cùng hướng, mỗi vùng hợp lệ có thể tạo vùng retest riêng; nếu
  chúng giao nhau thì hợp nhất thành vùng giao dịch dùng chung. SL được đặt
  ngoài vùng được retest.

### 6.3 SL, TP và risk

- Risk mỗi lệnh là **2% equity hiện tại** tại thời điểm entry. Tính khối lượng
  sao cho khoản lỗ mô phỏng tại SL không vượt risk amount; làm tròn lot xuống
  theo `volume_step`, không làm tròn lên. Nếu lot sau khi làm tròn thấp hơn
  `volume_min`, không vào lệnh.
- SL nằm ngoài mép xa của vùng OB/FVG được retest, thêm buffer **0.2 × ATR(14)
  3m**. Giá SL/TP phải hợp lệ theo tick size/digits của symbol.
- TP cố định tại liquidity pool đối diện gần nhất trên 9m; nếu không có pool
  hợp lệ thì tìm trên H4. Không có target hợp lệ thì bỏ setup.
- RR tối thiểu **1:2**, tính từ giá entry thực thi dự kiến đến SL và TP. Nếu
  dưới 1:2, bỏ setup.
- Dùng các hàm P&L, quy đổi tiền tệ và kiểm tra margin của paper trading hiện
  có. Không vào lệnh nếu contract/currency conversion không hỗ trợ hoặc margin
  không đủ.
- Chỉ một vị thế mở trên toàn tài khoản; nếu đang có vị thế thì không tạo
  entry mới.

### 6.4 Giới hạn lỗ ngày

- Giới hạn lỗ ngày là **2% equity đầu ngày**, theo múi giờ
  `Asia/Ho_Chi_Minh` (00:00 đến trước 00:00 ngày kế tiếp).
- Day P&L tính thay đổi equity kể từ mốc reset, bao gồm realized P&L và floating
  P&L. Khi chạm hoặc vượt giới hạn lỗ, chặn entry mới cho hết ngày; không tự
  đóng vị thế chỉ vì chạm daily loss. SL/TP và thao tác đóng thủ công vẫn hoạt
  động.
- Lưu mốc equity đầu ngày trong SQLite. Nếu app khởi động sau 00:00, tái dựng
  baseline từ trades đã lưu, vị thế và tick lịch sử tại ranh giới ngày. Nếu
  không thể xác định baseline một cách tin cậy, chặn auto entry và hiển thị
  nguyên nhân thay vì mặc định cho phép trade.

## 7. Điều khiển và hành vi vận hành

- Có trạng thái `OFF`, `RUNNING`, `PAUSED` và trạng thái chờ/bị chặn do dữ liệu
  hoặc risk; hiển thị rõ trên app cùng symbol, bias H4, setup stage, day P&L,
  ngưỡng daily loss và entry-block reason.
- Người dùng chủ động bật hoặc pause auto trên giao diện. Pause chặn entry mới,
  nhưng engine paper vẫn theo dõi SL/TP của vị thế đang mở.
- Trạng thái ON/OFF được lưu bền vững và khôi phục sau restart theo lựa chọn
  người dùng. Khi khôi phục ON, không entry cho đến khi MT5, tick quote, paper
  recovery, daily baseline và nến lịch sử cần thiết đã xác thực xong.
- Nếu dữ liệu stale/mất kết nối, recovery chưa hoàn tất, symbol không hỗ trợ,
  không đủ nến, hoặc trạng thái risk không xác định: không mở entry mới và
  cung cấp lý do cụ thể.
- Khi đổi symbol, engine chỉ đánh giá setup cho symbol mới được chọn; setup
  chờ của symbol cũ bị hủy. Vị thế đang mở trên symbol cũ vẫn được quản lý.

## 8. Kiến trúc đề xuất

- Thêm engine/strategy service độc lập nhận tick sau `PaperTradingService` xử
  lý protective exits, dùng cùng `MT5MarketDataService` và không tạo kết nối
  MT5 thứ hai.
- Tạo OHLC cho 3m/9m/H4/D1 từ tick store hiện có và cùng quy tắc giá midpoint
  của `resample_ticks`. Engine khởi động bằng warm-up lịch sử và chỉ dùng nến
  đã đóng; dữ liệu thiếu hoặc không đủ phủ phải chặn entry.
- Tách hàm xác định swing, FVG, OB, bias, retest, MSS/displacement, SL/TP, RR
  và risk sizing thành logic thuần có thể kiểm thử bằng DataFrame/fixtures.
- Thêm state store SQLite cho trạng thái auto, setup đang chờ và daily equity
  baseline. Tích hợp persistence theo migration tương thích dữ liệu paper hiện
  có; không xóa tài khoản, vị thế hoặc lịch sử.
- Auto engine gọi đúng đường mở vị thế paper hiện tại để tái sử dụng kiểm tra
  freshness, symbol, margin, tick size và dữ liệu tiền tệ. Không gọi MT5 order
  API.
- Thêm API status/control riêng dưới `/api/paper/auto/...` và các điều khiển
  tương ứng trên UI paper trading; lỗi bật/tắt và lỗi signal phải được trả/hiển
  thị rõ, không nuốt exception.

## 9. Gọi ý kiểm thử và tiêu chí chấp nhận

- Kiểm tra cấu trúc H4 tăng/giảm/không rõ; D1 trái bias không chặn H4; swing
  chưa xác nhận không tạo MSS.
- Kiểm tra warm-up fail-closed nếu thiếu 14 nến 3m, 5 nến 9m hoặc 9 nến H4.
- Kiểm tra điều kiện FVG 3 nến, OB trước displacement, thân nến đúng ranh giới
  1.5 ATR và nến đóng vượt swing.
- Kiểm tra state setup mới → chờ retest → chờ MSS/displacement → entry; vùng
  invalid, bias đổi, symbol đổi, hoặc setup đã dùng thì không entry trùng.
- Kiểm tra SL buffer 0.2 ATR trên 3m, TP 9m/fallback H4, RR đúng/ngay dưới/ngay trên
  1:2, và không entry nếu thiếu target.
- Kiểm tra risk size 2% với các volume step khác nhau, floor-to-step, dưới
  minimum, volume max, margin thiếu, conversion lỗi và quote stale.
- Kiểm tra daily loss reset theo `Asia/Ho_Chi_Minh`, realized + floating P&L,
  giới hạn đúng 2%, restart qua ngày, và fail-closed khi không dựng lại được
  baseline.
- Kiểm tra chỉ một vị thế toàn tài khoản; auto không entry khi paused, OFF,
  đang có vị thế, data/recovery không sẵn sàng; SL/TP vẫn chạy khi paused.
- Kiểm tra persistence mode/setup/risk state qua restart và tương thích SQLite
  hiện có.
- Xác nhận không có đường gọi MT5 order API; thao tác auto chỉ tạo paper
  position trong SQLite và hiển thị đúng trạng thái/lý do trên app.

## 10. Các quyết định để builder hoàn thiện trong kế hoạch

- Chọn cách đưa tick lịch sử và nến đã đóng tới engine bằng các interface hiện
  hữu; không nhân đôi cache hoặc kết nối MT5.
- Định nghĩa chi tiết cách dựng swing xác nhận dựa trên fractal 2 trái/2 phải
  theo cấu hình hiện có, cách xử lý timezone/biên nến từ timestamps MT5 và
  chống xử lý lặp cùng candle/tick.
- Chốt schema migration/persistence tối thiểu cho trạng thái engine, setup và
  daily baseline; phải giữ nguyên dữ liệu giấy hiện có.
- Đảm bảo auto không mở lệnh trong lúc warm-up/recovery hoặc khi baseline/day
  P&L chưa xác minh được.
