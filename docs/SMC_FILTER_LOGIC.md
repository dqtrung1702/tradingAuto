# SƠ ĐỒ VÀ TÀI LIỆU CÁC LỚP BỘ LỌC CỦA SMC AUTO TRADING

---

## 1. SƠ ĐỒ QUY TRÌNH LỌC TUẦN TỰ (FLOWCHART)

> [!NOTE]
> Các khối hình bên dưới đã được chuẩn hóa sang dạng khối chữ nhật có bo góc giúp toàn bộ nội dung hiển thị trọn vẹn, không bị cắt xén ở các góc.

```mermaid
flowchart TD
    %% Khởi đầu
    Start(["Nhận Tick mới từ MT5"]) --> Step0

    %% Lớp 0
    subgraph L0 ["LỚP 0: KIỂM SOÁT HỆ THỐNG & RỦI RO"]
        Step0["1. Báo giá mới: age <= 5.0s <br/>2. Daily Loss < 2% Equity<br/>3. Đủ nến: 14 M3, 5 M9<br/>4. Chưa có vị thế mở"]
    end
    Step0 -- "Vi phạm điều kiện" --> Drop0["DỪNG: Chờ phục hồi<br/>(recovery / loss_limit)"]
    Step0 -- "Thỏa mãn an toàn" --> Step1

    %% Lớp 1
    subgraph L1 ["LỚP 1: XU HƯỚNG CẤU TRÚC (BIAS)"]
        Step1["Xác định cấu trúc M9:<br/>- Đỉnh/Đáy xác nhận (left=2, right=2)<br/>- HH + HL => BUY<br/>- LL + LH => SELL"]
    end
    Step1 -- "Chưa rõ cấu trúc (null)" --> Drop1["DỪNG: Chờ tạo sóng mới<br/>(gate: local_bias)"]
    Step1 -- "Bias = BUY hoặc SELL" --> Step2

    %% Lớp 2
    subgraph L2 ["LỚP 2: TÌM VÙNG SETUP M9"]
        Step2["Quét vùng FVG & Order Block:<br/>- Cùng chiều với Bias M9<br/>- Vùng đóng trước nến hiện tại<br/>- Chưa bị đóng nến xuyên thủng"]
    end
    Step2 -- "Không có vùng hợp lệ" --> Drop2["DỪNG: Chờ tạo FVG/OB mới<br/>(gate: zone)"]
    Step2 -- "Chọn vùng mới nhất" --> StateCand["LƯU SETUP VÀO DATABASE<br/>Trạng thái: CANDIDATE"]

    %% Lớp 3
    subgraph L3 ["LỚP 3: KIỂM TRA CHẠM VÙNG (RETEST)"]
        StateCand --> Step3["Theo dõi nến M9 và M3:<br/>Giá chạm vào vùng Setup<br/>(Low <= Zone.Upper & High >= Zone.Lower)"]
    end
    Step3 -- "Chưa chạm mép" --> WaitRetest["CHỜ: Tiếp tục đợi Retest<br/>(stage: candidate)"]
    Step3 -- "Nến đóng cửa xuyên thủng" --> Inval["HỦY SETUP: Bị đâm thủng<br/>(Quay lại Lớp 2 tìm vùng mới)"]
    Step3 -- "Chạm hợp lệ" --> StateRetest["CHUYỂN TRẠNG THÁI: RETEST<br/>Ghi nhận mốc retest_at"]

    %% Lớp 4
    subgraph L4 ["LỚP 4: XÁC NHẬN ĐẢO CHIỀU M3 (MSS DISPLACEMENT)"]
        StateRetest --> Step4["Nến M3 đóng sau retest_at:<br/>1. Phá vỡ Swing đối diện (BOS/MSS)<br/>2. Thân nến bứt phá:<br/>   abs(Close - Open) >= 0.5 * ATR(14)"]
    end
    Step4 -- "Chưa có nến M3 bứt phá" --> WaitMSS["CHỜ: Đợi nến M3 xác nhận<br/>(gate: mss_displacement)"]
    Step4 -- "Thỏa mãn MSS & Xung lực" --> StateSignal["PHÁT TÍN HIỆU:<br/>SIGNAL READY"]

    %% Lớp 5
    subgraph L5 ["LỚP 5: MỤC TIÊU & TỶ LỆ R:R"]
        StateSignal --> Step5["Tính Stop Loss & Take Profit:<br/>- Entry: Giá Ask/Bid hiện tại<br/>- SL: Cạnh ngoài Zone +- 0.2*ATR<br/>- TP: Pool thanh khoản đạt R:R >= 1:1<br/>  (Nếu thiếu: tự phóng chiếu TP 1:1)"]
    end
    Step5 -- "R:R < 1:1 hoặc Risk <= 0" --> Drop5["DỪNG: R:R không hợp lệ<br/>(gate: risk_reward)"]
    Step5 -- "R:R >= 1:1 hợp lệ" --> Step6

    %% Lớp 6
    subgraph L6 ["LỚP 6: CHUẨN HÓA BƯỚC GIÁ & KHỚP LỆNH"]
        Step6["1. Làm tròn SL, TP theo tick_size (0.01)<br/>2. Tính Volume theo Risk 2% tài khoản<br/>3. Kiểm tra đủ Margin khả dụng"]
    end
    Step6 -- "Lỗi Margin / Validate" --> Drop6["Từ chối mở vị thế"]
    Step6 -- "Kiểm duyệt thành công" --> Exec(["KHỚP LỆNH MỞ VỊ THẾ<br/>- Gửi lệnh vào MT5 / Paper<br/>- Reset Setup về None<br/>- Báo qua Telegram"])

    %% Định kiểu màu sắc trực quan
    classDef startNode fill:#1e293b,stroke:#38bdf8,stroke-width:1px,color:#f8fafc;
    classDef passNode stroke:#10b981,stroke-width:1px,color:#ecfdf5;
    classDef waitNode fill:#451a03,stroke:#f59e0b,stroke-width:1px,color:#fef3c7;
    classDef dropNode fill:#4c0519,stroke:#f43f5e,stroke-width:1px,color:#ffe4e6;
    classDef execNode fill:#047857,stroke:#34d399,stroke-width:1px,color:#ffffff;

    class Start startNode;
    class Step0,Step1,Step2,Step3,Step4,Step5,Step6 passNode;
    class StateCand,StateRetest,StateSignal passNode;
    class WaitRetest,WaitMSS waitNode;
    class Drop0,Drop1,Drop2,Inval,Drop5,Drop6 dropNode;
    class Exec execNode;
```

---

## 2. SƠ ĐỒ CHUYỂN TRẠNG THÁI (STATE MACHINE)

```mermaid
stateDiagram-v2
    [*] --> Idle: Server khởi động / Không có setup

    Idle --> Candidate: Lớp 1 (Bias rõ) + Lớp 2 (Tìm thấy FVG/OB mới)
    
    Candidate --> Candidate: Giá chưa chạm vào vùng (tiếp tục theo dõi)
    Candidate --> Idle: Nến đóng cửa đâm thủng vùng (Invalidated)
    Candidate --> Idle: Cấu trúc M9 đổi chiều Bias
    
    Candidate --> Retest: Lớp 3 đạt (Nến M9 hoặc M3 chạm vào vùng)
    
    Retest --> Retest: Đang trong vùng, chờ nến M3 xác nhận
    Retest --> Idle: Nến đóng cửa đâm thủng mép ngoài (Invalidated)
    Retest --> Idle: Cấu trúc M9 đổi chiều Bias
    
    Retest --> SignalReady: Lớp 4 đạt (Nến M3 đóng MSS + Thân nến >= 0.5*ATR)
    
    SignalReady --> Filled: Lớp 5 & Lớp 6 đạt (SL/TP tròn tick_size, đủ Margin)
    SignalReady --> Idle: Lỗi kiểm duyệt sàn / Bỏ qua tín hiệu
    
    Filled --> Idle: Chốt lời (TP), Cắt lỗ (SL) hoặc đóng thủ công
```

---

## 3. BẢNG TỔNG HỢP CHI TIẾT 7 LỚP BỘ LỌC

| Tầng lọc | Tên bộ lọc | Điều kiện kỹ thuật & Công thức | Trạng thái hiển thị trong Log | Hành động khi không đạt |
| :---: | :--- | :--- | :--- | :--- |
| **Lớp 0** | **Kiểm soát Hệ thống & Rủi ro** | • Độ trễ báo giá $\le 5.0\text{s}$<br/>• $\text{Daily Loss} < 2\%$ Equity mốc 00:00 HCM<br/>• Đã đủ 14 nến M3, 5 nến M9, 9 nến H4/H1<br/>• Chưa có vị thế hoặc cycle nào đang mở | `gate: quote_freshness`<br/>`gate: daily_loss`<br/>`gate: recovery` | Chặn vào lệnh, bảo vệ an toàn tài khoản. |
| **Lớp 1** | **Xu hướng Cấu trúc (Bias)** | • Quét Fractal `confirm_swings(left=2, right=2)` trên M9<br/>• **Buy**: Có Higher High VÀ Higher Low<br/>• **Sell**: Có Lower High VÀ Lower Low | `gate: local_bias`<br/>*(Lý do: SMC requires a confirmed 9m structure bias)* | Tạm dừng, không chọn vùng ngược xu hướng. |
| **Lớp 2** | **Vùng Setup M9 (OB / FVG)** | • Vùng Order Block hoặc FVG cùng chiều Bias<br/>• Vùng phải tạo ở nến đã đóng: $\text{formed\_at} < \text{last\_time}$<br/>• Chưa bị đóng nến xuyên thủng mép:<br/>  + Buy: $\text{Close} \ge \text{Zone}_{\text{lower}}$<br/>  + Sell: $\text{Close} \le \text{Zone}_{\text{upper}}$ | `gate: zone`<br/>*(Lý do: No valid 9m setup is active)* | Đợi nến M9 mới tạo vùng thanh khoản hợp lệ. |
| **Lớp 3** | **Kiểm tra Chạm Vùng (Retest)** | • Nến M9 hoặc M3 chạm vào khoảng giá của vùng:<br/>  $$\text{Low} \le \text{Zone}_{\text{upper}} \quad \text{và} \quad \text{High} \ge \text{Zone}_{\text{lower}}$$ | `gate: retest`<br/>`stage: candidate`<br/>*(Lý do: Waiting for a closed 9m/3m retest)* | Giữ trạng thái `candidate`, tuyệt đối không bán đuổi/mua đuổi khi giá chưa hồi. |
| **Lớp 4** | **Xác nhận Đảo chiều M3 (Displacement)** | • Nến M3 đóng cửa sau mốc `retest_at`<br/>• **BOS/MSS**: Nến M3 phá vỡ đỉnh/đáy vi mô đối diện<br/>• **Xung lực**: $|\text{Close} - \text{Open}| \ge 0.5 \times \text{ATR}(14)_{\text{M3}}$ | `gate: mss_displacement`<br/>*(Lý do: No same-side 3m MSS/displacement)* | Tiếp tục chờ nến M3 có lực bứt phá rõ ràng. |
| **Lớp 5** | **Quản trị R:R & Mục tiêu (Target)** | • $\text{Entry}$: Giá thị trường thực tế (Bid/Ask)<br/>• $\text{SL}$: Mép ngoài Zone $\pm (0.2 \times \text{ATR}(14)_{\text{M3}})$<br/>• $\text{Risk} = |\text{Entry} - \text{SL}| > 0$<br/>• $\text{TP}$: Quét Pool thanh khoản đạt $\text{Reward} \ge \text{Risk}$ ($R:R \ge 1:1$). Nếu không có pool xa: **tự động phóng chiếu TP theo tỷ lệ cố định 1:1** | `gate: risk_reward`<br/>`gate: signal_ready` | Từ chối lệnh nếu rủi ro lớn hơn lợi nhuận kỳ vọng. |
| **Lớp 6** | **Chuẩn hóa Bước giá & Khớp lệnh** | • **Làm tròn tick size**: `_snap_price` theo bước giá `0.01` và 2 chữ số thập phân của XAUUSD<br/>• **Quản lý vốn**: Tính Volume (Lot) theo ngân sách rủi ro 2%<br/>• **Ký quỹ**: $\text{Margin Required} \le \text{Margin Available}$ | `gate: filled`<br/>*(Vị thế mở thành công)* | Từ chối nếu thiếu ký quỹ hoặc sai quy chuẩn sàn. |
