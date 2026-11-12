# Thiết kế chế độ SMC Scalp 9m/3m

**Trạng thái:** Đã được người dùng duyệt để triển khai  
**Ngày:** 2026-11-02

## 1. Mục tiêu

Thêm chế độ scalp paper để tạo thêm cơ hội giao dịch trên symbol đang chọn, đồng thời cho biết rõ từng điều kiện entry đang đạt hay bị chặn. Mục tiêu quan sát là khoảng 2–3 lần khớp mỗi giờ; đây là mục tiêu đo lường, không phải cam kết vì số tín hiệu phụ thuộc dữ liệu và thị trường.

Chế độ mới dùng setup 9m và xác nhận 3m. H4 chỉ hiển thị tham khảo, không chặn hướng giao dịch. TP ngắn được tính theo ATR 3m. Cho phép tối đa ba lệnh DCA thêm cho cùng chu kỳ khi có xác nhận mới, với tổng rủi ro stop của cả chu kỳ scalp không quá 2% equity lúc bắt đầu. Vị thế manual có thể cùng tồn tại và ngân sách rủi ro của chúng được tính riêng.

## 2. Hiện trạng và vấn đề

- Chế độ hiện có dùng H4 làm bias bắt buộc, setup/retest 9m, xác nhận MSS/displacement 3m, liquidity target và RR tối thiểu 1:2.
- Khi H4 không đủ swing để xác định bias, engine không tạo setup; trạng thái chỉ hiện `bias=null`, `setup=idle` và không giải thích funnel tín hiệu.
- Chế độ hiện tại chỉ cho phép một paper position trên toàn tài khoản và chưa hỗ trợ DCA.
- Dữ liệu `XAUUSDm` gần đây có các tick quanh 2000 trong khi giá lân cận quanh 3900; candle bị ảnh hưởng có thể làm sai swing và ATR.
- Giới hạn lỗ ngày hiện tại là 2% equity. Cycle risk budget cũng là 2% equity tại lúc bắt đầu chu kỳ, nhưng không đồng nhất với mức lỗ thực hiện trong ngày do baseline ngày, P&L manual và giá khớp khi stop có thể khác.

## 3. Mục tiêu / ngoài phạm vi

### Mục tiêu

- Thêm lựa chọn chế độ `Scalp 9m/3m`, không đổi hành vi chế độ SMC hiện tại.
- Xác định hướng cục bộ từ cấu trúc swing 9m; vẫn hiển thị H4 bias nhưng không dùng nó làm gate.
- Giữ setup zone/retest 9m và MSS/displacement nến đóng 3m.
- Dùng TP chu kỳ ngắn theo ATR(14) 3m, dựa trên giá vốn bình quân.
- Cho phép tối đa 3 lần thêm DCA sau lệnh đầu, chỉ khi giá bất lợi so với giá vốn bình quân và có xác nhận 9m/3m mới cùng hướng.
- Giới hạn tổng lỗ tới stop chung của chu kỳ ở 2% equity tại lúc bắt đầu chu kỳ.
- Hiển thị lý do chặn và bộ đếm funnel/fill để xác định chính xác điều kiện gây thiếu entry.
- Phát hiện dữ liệu giá bất thường và không dùng nến bị đánh dấu để tạo tín hiệu.
- Đo fill/hour, số chu kỳ, kết quả và spread trong kiểm thử lịch sử/paper trước khi coi mục tiêu tần suất đạt được.

### Ngoài phạm vi

- Không gửi lệnh thật sang broker.
- Không nới hay thay đổi chiến lược SMC hiện có.
- Không bảo đảm số lệnh, lợi nhuận hoặc kỳ vọng dương.
- Không tăng giới hạn lỗ ngày hiện tại trên 2%.
- Không cho phép nhiều chu kỳ scalp độc lập hoặc vị thế scalp ngược hướng cùng lúc.

## 4. Các hướng đã cân nhắc

1. **Giữ nguyên H4/9m/3m, chỉ thêm diagnostics và DCA.** Ít thay đổi nhất nhưng H4 vẫn có thể làm số entry rất thấp; TP liquidity/RR 1:2 không phù hợp mục tiêu TP ngắn.
2. **Nới các gate của chiến lược hiện tại.** Có thể sinh thêm lệnh nhưng làm thay đổi ý nghĩa chiến lược âm thầm và khó so sánh hành vi.
3. **Thêm một chế độ scalp paper riêng 9m/3m (được chọn).** Giữ nguyên chế độ SMC cũ, dùng 9m làm hướng và setup cục bộ, 3m xác nhận, TP theo ATR, quản lý DCA theo chu kỳ và làm rõ mọi gate. Đổi lại, cần thêm trạng thái chu kỳ nhiều vị thế, quản lý rủi ro tổng hợp, telemetry và kiểm thử lịch sử.

## 5. Hành vi chiến lược được chọn

### Hướng và setup

- Mỗi nến 9m đã đóng, xác định hướng cục bộ từ các swing 9m đã xác nhận bằng quy tắc cấu trúc hiện có: HH/HL là buy; LL/LH là sell; cấu trúc chưa rõ thì không có setup.
- H4 bias và D1 vẫn hiển thị như thông tin. H4 có thể ngược hướng scalp nhưng không tự chặn entry.
- Chỉ dùng OB/FVG hình thành trên nến 9m đã đóng. Setup phải được retest trên nến 9m đã đóng và chưa bị vô hiệu hóa.
- Mỗi nến 3m đã đóng sau retest 9m được đánh giá một lần. Xác nhận phải là MSS/displacement cùng hướng theo quy tắc hiện có.
- Nến chưa đóng không được tạo, retest, vô hiệu hóa setup hoặc xác nhận entry.

### Stop, TP và DCA

- Stop chung ban đầu đặt ngoài biên setup 9m, có buffer 0.2 × ATR(14) 3m. Stop được giữ cố định cho toàn chu kỳ.
- TP chu kỳ cách giá vốn bình quân 0.5 × ATR(14) 3m theo hướng lợi nhuận. Builder cần chốt sàn chống TP quá nhỏ so với spread; đề xuất dùng ít nhất 2 lần spread hiện tại.
- Thay liquidity target và RR tối thiểu 1:2 của chế độ cũ bằng TP ATR và giới hạn rủi ro chu kỳ. Các gate này chỉ thay đổi trong scalp mode.
- Tối đa 4 fill cho một chu kỳ (lệnh đầu + 3 DCA). DCA chỉ được thêm khi giá hiện tại bất lợi so với giá vốn bình quân và có một xác nhận setup/retest 9m + MSS/displacement 3m mới cùng hướng. Không đặt khoảng cách ATR tối thiểu; mỗi nến xác nhận chỉ được thêm tối đa một fill.
- Mỗi fill được sizing theo phần rủi ro còn lại để tổng lỗ ước tính của mọi vị thế tới stop chung không vượt 2% equity tại thời điểm mở chu kỳ. Nếu volume tối thiểu của symbol vượt ngân sách còn lại, không thêm lệnh và hiển thị lý do.
- Mức 2% là rủi ro tính tới stop chung, không phải bảo đảm lỗ thực tế tuyệt đối: nếu quote nhảy qua stop, paper simulator đóng theo quote quan sát được và P&L có thể vượt mức này. Không thêm circuit-breaker riêng cho cycle; status cần phân biệt risk-to-stop ước tính với P&L đã thực hiện.
- Cập nhật TP chu kỳ sau mỗi fill dựa trên giá vốn bình quân mới; mọi vị thế thuộc chu kỳ đóng đồng thời khi TP hoặc stop chung bị chạm.
- Vị thế manual có thể cùng tồn tại với scalp nhưng không được xem là leg DCA. Ngân sách 2% giới hạn riêng cho chu kỳ scalp; rủi ro tới SL của manual không trừ vào ngân sách cycle.
- Không mở chu kỳ scalp nếu đang có vị thế do một strategy auto khác quản lý. Vị thế manual có thể cùng tồn tại nhưng không được xem là leg DCA.
- Chỉ cho phép một chu kỳ scalp tại một thời điểm. Không cho đổi mode trong lúc chu kỳ scalp còn mở; chu kỳ đang mở tiếp tục được quản lý theo mode scalp qua restart.
- Giới hạn lỗ ngày hiện tại 2% vẫn giữ nguyên và được tính theo equity tài khoản, do đó P&L manual vẫn ảnh hưởng daily loss gate. Sau một chu kỳ đóng bằng SL, không khóa thêm đến hết ngày; entry tiếp theo chỉ bị chặn khi daily loss cộng dồn đạt 2% hoặc gate khác không đạt.

### Chẩn đoán và đo lường

- Status cần nêu mode, symbol, 9m local bias, H4 advisory bias, setup stage/zone, trạng thái chu kỳ, số fill, giá vốn bình quân, SL/TP, ATR, spread và rủi ro còn lại.
- Hiển thị quyết định gần nhất kèm lý do cụ thể: thiếu local bias, chưa có zone, đang chờ retest, chưa đủ MSS/displacement, dữ liệu nến bị đánh dấu, spread vượt sàn TP, vượt risk budget, daily loss, quote cũ, recovery chưa xong, v.v.
- Theo dõi số lượng qua funnel (zone → retest → confirmation → risk approved → fill), DCA fills và số chu kỳ trong cửa sổ trượt 60 phút; mục tiêu 2–3 lệnh/giờ được đo bằng fills gồm cả DCA. Hiển thị riêng số chu kỳ/hour để không nhầm số fills với số setup độc lập.
- Mỗi quyết định cần có timestamp và timeframe/giá trị đo được liên quan để kiểm tra vì sao bị loại; không ghi log mỗi tick nếu không có sự kiện/decision mới.

### Chất lượng dữ liệu

- Phát hiện outlier bằng tiêu chí rõ ràng, có thể kiểm thử; đánh dấu timeframe/bar bị ảnh hưởng và không dùng bar đó để tính swing, ATR, setup hoặc xác nhận.
- Không tự sửa hay nội suy giá tick bất thường thành giá giả.
- Khi chưa đủ chuỗi nến sạch để tính lại chỉ báo sau outlier, chặn entry tạm thời và báo rõ thời gian phục hồi cần thiết.
- Ngưỡng nhận diện outlier phải được builder xác định từ dữ liệu tick thực tế và có kiểm thử đối với cả outlier đơn lẻ lẫn biến động/gap hợp lệ.

## 6. Quyết định và giả định cần kiểm tra khi lập kế hoạch

- Mục tiêu `2–3 lệnh/giờ` được định nghĩa là fill executions trong giờ trượt và bao gồm DCA; dashboard cũng phải hiện riêng chu kỳ entry để đo chất lượng chiến lược.
- DCA có thể xảy ra khi giá bất lợi bất kỳ so với giá vốn bình quân chu kỳ (không cần đạt khoảng cách ATR) nhưng chỉ sau xác nhận mới; giới hạn cứng 3 lần thêm.
- TP ATR được tính từ ATR(14) 3m tại fill đầu tiên, giữ cố định trong chu kỳ; giá TP được cập nhật theo giá vốn bình quân sau mỗi fill.
- Cycle risk cap 2% áp dụng riêng cho tổng exposure tới stop chung của chu kỳ scalp; không dùng 2% riêng cho từng fill. Manual risk được tách riêng, nhưng P&L của mọi vị thế vẫn tham gia daily loss gate 2%.
- Chế độ hiện tại tiếp tục là mặc định sau khởi động để tránh thay đổi hành vi tự động; người dùng chủ động chọn scalp mode.

## 7. Tiêu chí thành công

- Có thể chuyển giữa SMC mode hiện tại và scalp 9m/3m; SMC mode hiện tại giữ nguyên hành vi và test.
- Scalp mode không vào khi thiếu local 9m bias, retest, closed 3m confirmation, quote/data readiness, hoặc risk budget.
- DCA không vượt 4 fill/chu kỳ và mọi fill dùng chung stop; tổng loss-to-stop không vượt 2% equity chu kỳ, kể cả khi có nhiều fill.
- TP được tính từ giá vốn bình quân, có sàn spread và đóng toàn chu kỳ; không còn áp dụng RR 1:2 hoặc liquidity target như gate trong scalp mode.
- Status giải thích gate đầu tiên/ngần nhất đang chặn và telemetry cho biết fill/hour cùng cycle/hour.
- Test hồi quy chứng minh nến chưa đóng, outlier, spread floor, risk sizing, daily loss, DCA cap, shared stop/TP, và phục hồi trạng thái không tạo entry/fill sai.
- Đánh giá trên dữ liệu lịch sử có spread: báo cáo fills/hour, cycles/hour, tỷ lệ TP/SL, drawdown và P&L sau chi phí. Nếu 2–3 fills/hour không đạt hoặc expectancy âm, báo kết quả; không tự nới thêm gate.

## 8. Các quyết định để builder đề xuất

- Cách lưu/khôi phục một chu kỳ gồm nhiều position, và cách đảm bảo TP/SL đóng toàn bộ chu kỳ nguyên tử khi có restart hoặc nhiều callback tick.
- Công thức/ngưỡng outlier không loại nhầm gap thật, và số nến sạch cần có sau bar bị loại.
- Spread floor chính xác cho TP 0.5 ATR, xét hướng đóng vị thế và chi phí hiện có của paper simulator.
- Cách bảo toàn mode đã chọn qua restart nhưng không tự bật auto nếu app đang OFF.
- Cách ngăn thao tác đóng tay/mất một leg làm chu kỳ scalp không còn đồng bộ; mode switch vẫn bị khóa đến khi toàn bộ leg scalp đã đóng.
