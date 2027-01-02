# NHẬT KÝ R&D & KIỂM ĐỊNH SÂU — RADARTRADING

## 2026-12-23 23:10 UTC — [deep_audit] Backfill: Deep research & graduation audit 32 luong (ALL) — `MONITOR`
- ID: `rj_20261223T231010Z_60f6bd` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-06`
- Giả thuyết: Danh gia 32 luong tren cua so tu 2026-08-15 de phan loai PROMOTE/KEEP/DEMOTE va phat hien CREEPING_SL.
- Tham số kiểm định: `baseline 32 flows (min_trades=15, min_pf=1.3, max_dd_r=6.5)`
- Artifacts: `scratch/deep_research_32flows/graduation_32flows.json`, `scratch/deep_research_32flows/autopsy_32flows.json`
- Kết luận: Backfill tu artifact ngay 23/12: PROMOTE_TO_LIVE=[T1], DEMOTE_TO_PAPER=[E1,G1,X10,B2,B3,B9], KEEP_PAPER=[B10,O3,G4], CREEPING_SL=[J1], low_tick_coverage=[]. Giu MONITOR de doi chieu them voi du lieu Live/Paper moi.

## 2026-12-23 23:10 UTC — [deep_audit] Backfill: B9 deep xray, experiments & parity drift (B9) — `INCONCLUSIVE`
- ID: `rj_20261223T231010Z_39e745` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-06`
- Giả thuyết: Kiem dinh bo loc box/stretch/OB cho BTCUSDc B9 va doi chieu parity.
- Tham số kiểm định: `box40_st23_ob08, box41_st24_ob08, box42_st23_ob08, box42_st24_ob08, box42_st25_ob08`
- Artifacts: `scratch/b9_research/b9_parity_drift.md`, `scratch/b9_research/post_sync_verify`
- Kết luận: Backfill tu scratch/b9_research (23/12): chua co file tong ket phan quyet cuoi cung, configs/flows_seed.json hien giu 15m/1h/4h disp=0.5 sl=3 chase=1.0; de INCONCLUSIVE (khong doan).

## 2026-12-23 23:10 UTC — [walk_forward] Backfill: E1 discovery plateau & blind OOS validation (E1) — `INCONCLUSIVE`
- ID: `rj_20261223T231010Z_db1caa` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-06`
- Giả thuyết: Kiem dinh bo loc plateau va blind OOS cho EURUSDc E1 tren tap 1y va aug-dec.
- Tham số kiểm định: `baseline_1y vs candidate_1y, baseline_aug_dec vs candidate_aug_dec`
- Artifacts: `scratch/e1_research/blind_oos_validation_e1.py`, `scratch/e1_research/discovery_plateau_e1.py`
- Kết luận: Backfill tu scratch/e1_research (23/12): chua co bao cao tong ket JSON/MD xac nhan phan quyet cuoi cung; de INCONCLUSIVE (khong doan).

## 2026-12-23 23:10 UTC — [rnd] Backfill: deep_opt 4 gia thuyet (breaker, mean_rev, BE plateau, L1) (O3, B3, X4, G4, B10, J1, G1, X1) — `INCONCLUSIVE`
- ID: `rj_20261223T231011Z_96a298` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-06`
- Giả thuyết: Thu nghiem align_setup cho breaker (O3/B3/X4/G4), sweep_lb cho mean_rev (B10/J1), be_rr 0.9-1.2 va london_ny_only cho L1 (G1/X1).
- Tham số kiểm định: `align_setup, sweep_lb, be_rr=0.9,1.0,1.1,1.2, london_ny_only`
- Artifacts: `scratch/deep_opt/res_h1_breaker.json`, `scratch/deep_opt/res_h2_mean_rev.json`, `scratch/deep_opt/res_h3_be_plateau.json`, `scratch/deep_opt/res_h4_l1.json`
- Kết luận: Backfill tu scratch/deep_opt (22/12): luu du 4 file ket qua nhung chua co bien ban tong hop phan quyet cuoi cung; de INCONCLUSIVE.

## 2026-12-23 23:10 UTC — [plateau] Backfill: X1 sweep chase / counter EMA21 / mss_body / trig_inv (X1) — `INCONCLUSIVE`
- ID: `rj_20261223T231011Z_0e1ec2` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-06`
- Giả thuyết: Toi uu bo loc chase, nguoc EMA21, mss_body va trigger invalidation cho XAUUSDc X1.
- Tham số kiểm định: `chase=1.25,1.50,1.75; cnt_e21=0.25,0.35,0.50,0.75; mss_body=1.25,1.45; trig_inv=true`
- Artifacts: `scratch/x1_opt/run_sweep.py`, `scratch/x1_opt/baseline`
- Kết luận: Backfill tu scratch/x1_opt (21/12): chua co file tong ket ket luan; de INCONCLUSIVE.

## 2026-12-23 23:10 UTC — [ab_test] Backfill: X7 HTF wall gate experiment (X7) — `INCONCLUSIVE`
- ID: `rj_20261223T231012Z_07325a` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-06`
- Giả thuyết: Kiem dinh anh huong cua HTF wall gate doi voi XAUUSDc X7 tren live parity.
- Tham số kiểm định: `baseline vs candidate run_x7_grid_live_parity`
- Artifacts: `scratch/exp_htf_wall_gate/run_x7_grid_live_parity.py`, `scratch/exp_htf_wall_gate/baseline`, `scratch/exp_htf_wall_gate/candidate`
- Kết luận: Backfill tu scratch/exp_htf_wall_gate (22/12): chua co bao cao phan quyet cuoi cung; de INCONCLUSIVE.

## 2026-12-23 23:10 UTC — [plateau] Backfill: O3 TF 5m/15m/1h + NYMEX + chase 2.5 (O3) — `ADOPTED`
- ID: `rj_20261223T231030Z_298c71` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-06`
- Giả thuyết: Ha khung O3 tu 15m/1h/4h ve 5m/15m/1h trong phien NYMEX 12-20 UTC va noi max_chase_atr=2.5 de giam DD va xoa CREEPING_SL_ALERT.
- Tham số kiểm định: `tf=15m/1h/4h vs 5m/15m/1h, nymex_12_20, max_chase_atr=1.8..3.5, retest_window=16`
- Tham số được chứng minh: `trigger_tf=5min, setup_tf=15min, macro_tf=1h, max_chase_atr=2.5, london_ny_only=true`
- Số liệu: `{"baseline_1y": {"n": 24, "net_r": 9.1, "pf": 2.01, "mdd_r": 6.04, "drift": "CREEPING_SL_ALERT"}, "proposed_1y": {"n": 49, "net_r": 13.78, "pf": 1.63, "mdd_r": 2.5, "drift": "STABLE"}, "baseline_tick95d": {"n": 11, "net_r": -2.49, "pf": 0.64}, "proposed_tick95d": {"n": 9, "net_r": 4.21, "pf": 2.4}}`
- Artifacts: `scratch/o3_research/phase4_ablation_report.json`, `scratch/o3_research/post_sync_verify`
- Kết luận: Backfill tu artifact ngay 23/12: step3a_nymex_chase2.5 tang Net 1y (+9.1->+13.78R), giam DD (6.04->2.5R), WF can bang (H1 +6.56R / H2 +7.22R), tick95d (-2.49->+4.21R), khop cau hinh hien hanh trong configs/flows_seed.json.

## 2026-12-23 23:10 UTC — [plateau] Backfill: X4 & X10 aligned TF and plateau sweep (X4, X10) — `INCONCLUSIVE`
- ID: `rj_20261223T231030Z_773477` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-06`
- Giả thuyết: Kiem dinh khung thoi gian 5m/1h/4h, 3m/9m/1h, 3m/9m/45m va retest_window cho XAUUSDc X4/X10.
- Tham số kiểm định: `5m_1h_4h, 3m_9m_1h, 3m_9m_45m, retest_window_bars=8,12,16,20`
- Số liệu: `{"X4_5m1h4h": {"n": 13, "net_r": 7.09, "pf": 2.42, "wr_pct": 61.5}, "X10_5m1h4h": {"n": 17, "net_r": 1.35, "pf": 1.15, "wr_pct": 47.1}}`
- Artifacts: `scratch/plateau_x4_x10/formatted_aligned.txt`, `scratch/plateau_x4_x10/aligned_plateau_report.json`
- Kết luận: Backfill tu scratch/plateau_x4_x10 (23/12): retest_window_bars cho ket qua REJECTED_SPIKE; X4 5m/1h/4h dat PF=2.42 (n=13), X10 hien doi sang 3m/9m/45m trong seed nhung chua co bien ban ADOPTED ro rang; de INCONCLUSIVE.

## 2026-12-23 23:19 UTC — [config_change] Baseline snapshot cau hinh hieu luc 32 luong (moc neo drift) (ALL) — `MONITOR`
- ID: `rj_20261223T231959Z_ec8965` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-22`
- Giả thuyết: Chup cau hinh hieu luc runtime (SQLite override + seed) lam moc neo cho research_journal drift; cac muc backfill truoc do khong co snapshot dung thoi diem.
- Kết luận: Moc neo ban dau 2026-12-24. Tai thoi diem chup, seed configs/flows_seed.json lech runtime SQLite o 5 luong: X5 swing_left 3->4, X7 displacement_mult 0.4->0.6, G2 macro_tf 4h->2h, T1 buffer_atr_mult 1.1->0.85 / buffer_cap_atr 1.25->1.0 / min_rsi_diff 4.0->2.0, B10 min_opposing_htf_ob_room_r 1.0->None. Runtime va backtest parity dung cung config_hash nen khong anh huong parity.
- Cấu hình chốt (effective_runtime): B1=`03ddb756c9b7da99`, B10=`ce8ced582c807926`, B11=`6ea02f34d5e6ffb8`, B2=`835420e5db9d5427`, B3=`62e8871cd0bfc40e`, B4=`86b9360dc3aa90ad`, B5=`1ff3c55c4358fff4`, B6=`fbe95761cf4a804b`, B7=`fa16a5088048a5c1`, B8=`c980702121156319`, B9=`0ce151d33372e6bb`, E1=`8c8ea89a8f71aed5`, E2=`4386aba2671444cc`, E3=`bc67d810be0d5de2`, G1=`9bac5cb2c7d47cd1`, G2=`618cdfe2e89fb95b`, G4=`4210c5bde43c61a8`, J1=`03f3d80569e89266`, O1=`157d9bfad445fbd9`, O2=`41c276ab052340c8`, O3=`51f127fe93b8f8da`, T1=`8b34c4b14b7285e2`, X1=`e2b2c7604937723b`, X10=`09484fad3298eb5b`, X2=`934e054b74a629f8`, X3=`b25f6d5b06981af4`, X4=`478372d3aafe895c`, X5=`e54febacedb16f31`, X6=`d23087addc300acd`, X7=`cf7a94710275e15e`, X8=`4ef9143551ffd04d`, X9=`aa22d20c42968c3e`

## 2026-12-23 23:30 UTC — [config_change] Dong bo configs/flows_seed.json theo cau hinh runtime SQLite (X5, X7, G2, T1, B10) — `ADOPTED`
- ID: `rj_20261223T233034Z_afc0fa` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-22`
- Giả thuyết: Seed lech runtime o 5 luong; neu SQLite bi khoi tao lai he thong se quay ve gia tri seed cu. Dong bo seed = runtime de loai bo rui ro, khong doi hanh vi giao dich.
- Tham số kiểm định: `X5 swing_left=4; X7 displacement_mult=0.6; G2 macro_tf=2h; T1 buffer_atr_mult=0.85, buffer_cap_atr=1.0, min_rsi_diff=2.0; B10 min_opposing_htf_ob_room_r=None`
- Tham số được chứng minh: `seed==runtime (effective config_hash aa7a2956c281e192 khong doi)`
- Artifacts: `scratch/seed_sync_20261224/flows_seed.before.json`, `scratch/seed_sync_20261224/apply_results.json`
- Kết luận: Dung apply_verified_flow_update (require_ab_pass=False vi khong doi runtime, hot_reload=False, 0 vi the mo). Runtime config_hash truoc/sau giong nhau; seed kem theo dong bo khoa van hanh live_mode/initial_balance theo runtime (X7 live=true, B10 live=true, T1 live=false, initial_balance 40->4000). update_smc_params.py nay ghi ca seed sau moi lan chinh tham so.
- Cấu hình chốt (effective_runtime): B10=`ce8ced582c807926`, G2=`618cdfe2e89fb95b`, T1=`8b34c4b14b7285e2`, X5=`e54febacedb16f31`, X7=`cf7a94710275e15e`

## 2026-12-24 12:21 UTC — [deep_audit] Agent Bus build dau tien: phat hien CONFIG_DRIFTED chua ghi nhat ky (B1, B2, X1) — `MONITOR`
- ID: `rj_20261224T122158Z_6c08e3` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-07`
- Giả thuyết: Cau hinh hieu luc runtime cua B1/B2/X1 lech snapshot neo rj_20261223T231959Z_ec8965 ma khong co muc nhat ky giai thich
- Tham số kiểm định: `B1 tf 5min/1h/4h->1h/4h/1d; B2 tf 15min/1h/4h->45min/3h/6h; X1 trigger_tf 5min->15min`
- Artifacts: `data/agent_bus/digest_latest.json`
- Kết luận: Ha tang Agent Bus (tools/agent_bus.py) moi, khong doi logic chien luoc. Build tren du lieu that: 3 luong DRIFTED (timeframe) so voi snapshot 2026-12-23 23:19 UTC, nguyen nhan goc chua xac dinh; da tao task config_change cho B1/B2/X1 va autopsy X1 (DEMOTE_TO_PAPER). Khong ghi snapshot de khong che mat drift; can nguoi dung xac nhan thay doi TF thu cong.

## 2026-12-24 12:41 UTC — [config_change] Backtest Live-Parity 30d & autopsy cho cau hinh hien tai B1/B2/X1 (chot snapshot moi) (B1, B2, X1) — `MONITOR`
- ID: `rj_20261224T124134Z_d47b57` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-07`
- Giả thuyết: Chup snapshot cau hinh runtime hien tai kem bang chung backtest True Live-Parity 30d va entry_autopsy de xu ly DRIFTED so voi moc 2026-12-23
- Tham số kiểm định: `B1 1h/4h/1d; B2 45min/3h/6h; X1 15min/1h/4h`
- Số liệu: `{"B1": {"n": 0, "net_r": 0.0}, "B2": {"n": 10, "wr": 40.0, "pf": 0.91, "net_r": -0.54, "dd_r": 3.11}, "X1": {"n": 3, "wr": 33.3, "pf": 0.52, "net_r": -0.96, "dd_r": 2.0}, "portfolio": {"n": 13, "wr": 38.5, "pf": 0.81, "net_r": -1.5, "max_dd_r": 4.0, "tick_exact_n": 12}}`
- Artifacts: `scratch/drift_audit_20261224/run_20261224T124057Z_29a2118d.json`
- Kết luận: 30d True Live-Parity (2026-11-24..2026-12-24): B1 n=0; B2 n=10 PF=0.91 Net=-0.54R (STABLE); X1 n=3 PF=0.52 Net=-0.96R (INSUFFICIENT_SAMPLE). Autopsy: 7/8 SL la WRONG_BIAS_OR_CHASE, phien NY (13-21 UTC) thua -4.40R (PF=0.27) trong khi Asia +0.80R va London +2.11R. Chup snapshot MONITOR de theo doi, chua du mau/hieu qua de ADOPTED.
- Cấu hình chốt (effective_runtime): B1=`26f3f7451c97c017`, B2=`ac49c1070f99236a`, X1=`0b4a3f1f444ffc59`
- Khóa thay đổi so với snapshot trước: B1: macro_tf, setup_tf, trigger_tf; B2: macro_tf, setup_tf, trigger_tf; X1: trigger_tf

## 2026-12-24 15:49 UTC — [deep_audit] Danh gia tan suat bop co 32 luong (read-only) (ALL) — `MONITOR`
- ID: `rj_20261224T154949Z_55b65a` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-07`
- Giả thuyết: Thong ke tan suat tin hieu, hieu suat baseline va cong chan 24h tren 32 luong tu recommendations.json
- Kết luận: Read-only summary tu recommendations.json va routine_context_state.json: cum chu luc XAU (X7,X5,X3,X2,X8) va BTC (B2,B9,B8); cum yeu B4,B5,B7,B11; 0 lenh X1/E1/G4; blackout=0.

## 2026-12-24 15:58 UTC — [parity_investigation] Danh gia 4 lan cong chan 24h (X1/X5/X7) & phat hien rac TRAP_TEST (X1, X5, X7) — `MONITOR`
- ID: `rj_20261224T155835Z_9fe590` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-07`
- Giả thuyết: Kiem tra xem 2 lan X1 antitrap_shield, 1 lan X5 dead_rollover, 1 lan X7 sl_chase_filter chan dung hay sai
- Kết luận: X7 SELL sl_chase_filter @2026-12-23T13:45Z: CHAN DUNG (gia tu 3577.86 bat tang +60.36 len 3638.22). X5 SELL dead_rollover @2026-12-23T23:15Z: CHAN DUNG (gia tu 3625.58 quet nguoc +37.06 len 3662.64). X1 antitrap_shield (2 lan): BAN GHI RAC TU UNIT TEST (trap_code=TRAP_TEST, bar_time=2026-11-10T01:27Z, entry=2605/stop=2600) bi lot vao data/tuning/live_journal.jsonl.

## 2026-12-24 21:15 UTC — [parity_investigation] Daily Ops 25/12: Parity 24h & dieu tra LOGIC_PARITY_ALERT B5/B8 (B2, B5, B8) — `MONITOR`
- ID: `rj_20261224T211514Z_3ea638` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-07`
- Giả thuyết: 2 LOGIC_PARITY_ALERT (DB_ONLY_UNEXPLAINED) tren B8 (00:30Z) va B5 (11:45Z) phat sinh do doi Timeframe trong SQLite luc 2026-12-24 15:28:39Z sau khi lenh da mo, giong co che B2 (BT_ONLY).
- Tham số kiểm định: `parity_drift_audit 24h 2026-12-24 04:00 VN vs live_journal & experimental_flow_configs`
- Artifacts: `scratch/parity_audits/run_20261224T211033Z_e7d8dffa.json`
- Kết luận: live_journal.jsonl xac nhan B8 (00:30:03Z) mo lenh tren 5m/15m/1h va B5 (11:45:06Z) mo tren 15m/1h/4h; luc 15:28:39Z SQLite doi TF sang B8=3m/9m/45m, B5=20m/1h/4h (cung B1,B2,B3,B6,X1,X6 -> CONFIG_DRIFTED 8/32). parity_drift_audit chua mien tru timeframe_migrated_after_signal cho nhanh DB_ONLY nen B5/B8 bi gan PARITY_LOCKED. Tuning 14d/28d khong ap tham so nao (apply=[]).

## 2026-12-25 02:54 UTC — [plateau] R&D kiem dinh sau Plateau 6 cua so cho X1, X6 va dong bo Code Default X5, X7 (X1, X5, X6, X7) — `ADOPTED`
- ID: `rj_20261225T025432Z_0ffde9` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-08`
- Giả thuyết: X1 bi lech SQLite 20m/1h/3h gay lo -5.22R 1Y26 va X6 bi lech 3m/12m/45m phi dieu hoa (45/12=3.75) lam PF=1.21 va -0.31R 1Y26; khoi phuc X1 ve 5m/1h/4h va X6 ve 3m/9m/45m (45/9=5.0) nam tren binh nguyen 4-6 diem vuot 5/5 cong chong overfit; dong bo Code Default X5 swing_left=4 va X7 displacement_mult=0.60 khop SSOT 3 tang
- Tham số kiểm định: `X1 tf_arch [20m/1h/3h..5m/1h/4h], max_chase_atr [1.5..2.5], buffer_atr_mult [0.5..1.0], e21_shield [0.15..0.5,None]; X6 setup_tf [6m,9m,12m,15m], buffer_atr_mult [0.85..1.30], primary_rr [1.2..1.6]; X5 swing_left [2..6], buffer_atr_mult [0.40..0.65]; X7 displacement_mult [0.40..0.65], primary_rr [1.40..1.75]`
- Tham số được chứng minh: `X1 trigger_tf=5min,setup_tf=1h,macro_tf=4h (max_chase_atr=2.0); X6 trigger_tf=3min,setup_tf=9min,macro_tf=45min (buffer_atr_mult=1.15); X5 swing_left=4 (Code Default==Seed==SQLite); X7 displacement_mult=0.60,primary_rr=1.40 (Code Default==Seed==SQLite)`
- Số liệu: `{"X1_aug15_before": 2.82, "X1_aug15_after": 9.14, "X1_1y26_before": -5.22, "X1_1y26_after": 11.0, "X6_aug15_before": 3.65, "X6_aug15_after": 7.97, "X6_1y26_before": -0.31, "X6_1y26_after": 7.46, "portfolio_aug15_before": 138.69, "portfolio_aug15_after": 149.33}`
- Artifacts: `scratch/xau_research/autopsy_aug15.json`, `scratch/xau_research/phase2_aug15_scored.json`, `scratch/xau_research/phase3_6window_verify.json`, `scratch/xau_research/post_sync_verify/run_20261225T025051Z_d8b5d2a5.json`
- Kết luận: Quet 309 diem luoi tren 6 cua so (Aug15, 45d, Full 1Y 2026 100% Tick-Exact, Blind OOS H1-2026, Blind OOS 2025, Full 17M): X1 5m/1h/4h dat +9.14R PF=2.83 DD=2.00R (Aug15) va +11.00R PF=1.79 DD=4.00R (+16.22R, 5/5 Gates PASS tren 1Y26); X6 3m/9m/45m dat +7.97R PF=1.80 DD=3.14R (5/5 Gates PASS tren Aug15, RejExp=-0.093R) va +7.46R (+7.77R tren 1Y26); bac bo X1 e21_shield (Marginal Value -0.60R) va X7 primary_rr>1.40 (suy thoai OOS H1-26 & OOS 2025); dong bo Code Default X5 swing_left=4 va X7 displacement_mult=0.60.
- Cấu hình chốt (effective_runtime): X1=`e2b2c7604937723b`, X5=`e54febacedb16f31`, X6=`d23087addc300acd`, X7=`cf7a94710275e15e`
- Khóa thay đổi so với snapshot trước: X1: trigger_tf

## 2026-12-25 02:54 UTC — [config_change] Xu ly CONFIG_DRIFTED khong nhat ky tren SQLite cho X1 (5m/1h/4h) va X6 (3m/9m/45m) (X1, X6) — `ADOPTED`
- ID: `rj_20261225T025454Z_1d2c54` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-08`
- Giả thuyết: experimental_flow_configs tren SQLite cua X1 (20m/1h/3h) va X6 (3m/12m/45m) bi lech khoi configs/flows_seed.json va paper_symbol_auto_state khong co nhat ky R&D; khoi phuc qua radartrading_apply_verified_update sau khi vuot 5/5 cong chong overfit
- Tham số kiểm định: `X1 20min/1h/3h -> 5min/1h/4h; X6 3min/12min/45min -> 3min/9min/45min`
- Tham số được chứng minh: `X1 trigger_tf=5min,setup_tf=1h,macro_tf=4h; X6 trigger_tf=3min,setup_tf=9min,macro_tf=45min`
- Số liệu: `{"X1_1y26_delta_r": 16.22, "X6_aug15_delta_r": 4.32}`
- Artifacts: `scratch/xau_research/phase3_6window_verify.json`, `scratch/xau_research/post_sync_verify/run_20261225T025051Z_d8b5d2a5.json`
- Kết luận: Da dong bo 3 tang SSOT (SQLite paper_symbol_auto_state + experimental_flow_configs + configs/flows_seed.json + Code Default) cho X1 va X6 qua radartrading_apply_verified_update voi 0 vi the mo va 5/5 Gates PASS.
- Cấu hình chốt (effective_runtime): X1=`e2b2c7604937723b`, X6=`d23087addc300acd`

## 2026-12-25 02:54 UTC — [plateau] Kiem dinh sau Plateau 6 cua so cho X2, X3, X4, X8, X9, X10 — giu nguyen cau hinh tai tam binh nguyen (X2, X3, X4, X8, X9, X10) — `REJECTED`
- ID: `rj_20261225T025457Z_d5fd7a` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-08`
- Giả thuyết: Khao sat luoi da chieu va cac bo loc bo sung (align_setup_bias, max_chase_atr, buffer_atr_mult, max_mss_body_atr, min_opposing_htf_ob_room_r, max_box_width_atr) tren X2, X3, X4, X8, X9, X10 qua 6 cua so
- Tham số kiểm định: `X2 disp [0.45..0.70], chase [0.65..1.10], score [2.25..3.00]; X3 align_setup_bias [False,True], disp [0.42..0.58], chase [0.80..0.95]; X4 disp [0.45..0.70], chase [1.75..3.00], align_setup_bias; X8 lookback [16..24], chase [0.70..1.30], ob_room, box_width, e21_stretch; X9 buffer_atr_mult [0.50..0.90]; X10 max_mss_body_atr [1.15..1.65], macro_tf [30m,45m,1h]`
- Số liệu: `{"X2_aug15_r": 14.27, "X3_aug15_r": 7.21, "X4_aug15_r": 13.57, "X8_aug15_r": 14.14, "X9_aug15_r": 19.42, "X10_aug15_r": 17.55}`
- Artifacts: `scratch/xau_research/phase2_aug15_scored.json`, `scratch/xau_research/phase3_6window_verify.json`
- Kết luận: Bac bo moi bien the sua doi tren X2, X3, X4, X8, X9, X10 vi cau hinh hien hanh da nam ngay tam binh nguyen phang 4-6 diem: X2 chase=0.95 la dinh nhon span=1; X3 align_setup_bias=True chi dat span=1..2 va roi xuong -4.01R tai disp=0.54; X4 align_setup_bias co RejExp=+1.08R; X8 moi bo loc phu co RejExp>+0.28R; X9 buffer>=0.65 truot 1YGates va OOSH1 giam -1.80R; X10 max_mss_body<=1.55 chi cat 1/152 lenh (+0.56R, khong du nguong tac dong thuc chat).
- Cấu hình chốt (effective_runtime): X10=`09484fad3298eb5b`, X2=`934e054b74a629f8`, X3=`b25f6d5b06981af4`, X4=`478372d3aafe895c`, X8=`4ef9143551ffd04d`, X9=`aa22d20c42968c3e`

## 2026-12-25 07:47 UTC — [plateau] Kiểm định Plateau 6 cửa sổ & đồng bộ SSOT 3 tầng nhóm BTCUSDc (B1,B2,B3,B5,B6,B8,B10) (B1, B2, B3, B5, B6, B8, B10) — `ADOPTED`
- ID: `rj_20261225T074706Z_247c92` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-08`
- Giả thuyết: Khôi phục khung chuẩn Seed/Code cho B1 (5m/1h/4h), B2 (15m/1h/4h), B5 (15m/1h/4h), B6 (15m/1h/4h); chuẩn hóa tỷ lệ hài hòa khung tổ chức 1:3:4 cho B3 OB Breaker (5m/15m/1h) và B8 SFP Scalp (3m/9m/1h); đồng bộ khiên cản HTF OB min_opposing_htf_ob_room_r=1.0 cho B10 sẽ triệt tiêu suy hao OOS H1-2026 và vượt 5 cổng chống overfit.
- Tham số kiểm định: `273 điểm Pha 2 + 68 điểm Pha 3 trên 6 cửa sổ (Aug15, 45d, Full 1Y-2026 34.86M ticks, Blind OOS H1-2026, OOS Q1, OOS Q2)`
- Tham số được chứng minh: `B1=5min/1h/4h; B2=15min/1h/4h; B3=5min/15min/1h; B5=15min/1h/4h; B6=15min/1h/4h; B8=3min/9min/1h; B10.min_opposing_htf_ob_room_r=1.0`
- Số liệu: `{"aug15_portfolio": {"base_net_r": 60.66, "cand_net_r": 114.27, "base_pf": 1.36, "cand_pf": 1.55, "base_mdd_r": 13.52, "cand_mdd_r": 12.59}, "full_1y_2026": {"base_net_r": 98.01, "cand_net_r": 206.12, "delta_r": 108.11}, "blind_oos_h1_2026": {"base_net_r": 36.35, "cand_net_r": 91.87, "delta_r": 55.52}}`
- Artifacts: `scratch/btc_research/phase1_xray_report.json`, `scratch/btc_research/phase2_6window_plateau_report.json`, `scratch/btc_research/phase3_6window_verify.json`, `scratch/btc_research/post_sync_verify/run_20261225T074153Z_54f1ec06.json`, `scratch/btc_research/final_ab_and_graduation.json`
- Kết luận: Hoàn tất kiểm định Plateau 6 cửa sổ & đồng bộ SSOT 3 tầng cho 7 luồng BTC: Aug15 Net R tăng +60.66R -> +114.27R (PF 1.36->1.55, MaxDD 13.52R->12.59R); Full 1Y-2026 tăng +98.01R -> +206.12R (+108.11R); Blind OOS H1-2026 tăng +36.35R -> +91.87R (+55.52R); 0 cặp trùng lệnh >= 50%.
- Cấu hình chốt (effective_runtime): B1=`03ddb756c9b7da99`, B10=`239ff19bee06d8ac`, B2=`835420e5db9d5427`, B3=`aec2098dbc6b690c`, B5=`1ff3c55c4358fff4`, B6=`fbe95761cf4a804b`, B8=`72b12d4500c86051`
- Khóa thay đổi so với snapshot trước: B1: macro_tf, setup_tf, trigger_tf; B10: min_opposing_htf_ob_room_r; B2: macro_tf, setup_tf, trigger_tf; B3: macro_tf, setup_tf, trigger_tf; B8: setup_tf, trigger_tf

## 2026-12-25 07:48 UTC — [config_change] Xử lý CONFIG_DRIFTED & đồng bộ SSOT 3 tầng cho B1,B2,B3,B5,B6,B8 (B1, B2, B3, B5, B6, B8) — `ADOPTED`
- ID: `rj_20261225T074809Z_4c8b1f` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-08`
- Giả thuyết: Loại bỏ hoàn toàn sai lệch cấu hình khung thời gian không qua nhật ký giữa SQLite experimental_flow_configs, paper_symbol_auto_state, configs/flows_seed.json và DEFAULT_BTC_FLOWS.
- Tham số kiểm định: `B1: 1h/4h/12h->5m/1h/4h; B2: 45m/3h/12h->15m/1h/4h; B3: 9m/45m/3h & 9m/20m/4h->5m/15m/1h; B5: 20m/1h/4h->15m/1h/4h; B6: 45m/3h/12h->15m/1h/4h; B8: 3m/9m/45m & 5m/15m/1h->3m/9m/1h`
- Tham số được chứng minh: `B1=5min/1h/4h; B2=15min/1h/4h; B3=5min/15min/1h; B5=15min/1h/4h; B6=15min/1h/4h; B8=3min/9min/1h`
- Artifacts: `scratch/btc_research/post_sync_verify/run_20261225T074153Z_54f1ec06.json`, `scratch/btc_research/final_ab_and_graduation.json`
- Kết luận: Đã áp dụng qua apply_verified_flow_update (0 vị thế mở trên cả 6 luồng), khớp 100% giữa Code Default, configs/flows_seed.json, experimental_flow_configs và paper_symbol_auto_state.
- Cấu hình chốt (effective_runtime): B1=`03ddb756c9b7da99`, B2=`835420e5db9d5427`, B3=`aec2098dbc6b690c`, B5=`1ff3c55c4358fff4`, B6=`fbe95761cf4a804b`, B8=`72b12d4500c86051`

## 2026-12-25 07:48 UTC — [parity_investigation] Giải mã gốc rễ PARITY_LOGIC_ALERT trên B5, B8 & xác nhận 0 LOGIC_ALERT sau đồng bộ SSOT (B5, B8) — `ADOPTED`
- ID: `rj_20261225T074812Z_addf0c` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-08`
- Giả thuyết: Cảnh báo DB_ONLY_UNEXPLAINED ngày 24/12 trên B5 (178548966 mở 11:45Z) và B8 (179629393 mở 00:30Z) bắt nguồn từ việc SQLite bị đổi khung thời gian giữa ngày (B5 15m->20m, B8 Macro 1h->45m) sau khi lệnh đã khớp trên MT5, không phải lệch code giữa app/ và scripts/backtest_live_parity.py.
- Tham số kiểm định: `Đối chiếu 361/361 lệnh CLI vs MmapBundle 1:1 và chạy tools/parity_drift_audit.py --run-backtest --since-vn 2026-12-24 04:00 --strict`
- Tham số được chứng minh: `B5=15min/1h/4h; B8=3min/9min/1h`
- Artifacts: `scratch/btc_research/parity_btc_24h.json`, `scratch/parity_audits/latest_drift.json`
- Kết luận: Khớp 1:1 100% (361/361 lệnh CLI vs MmapBundle; lệnh DB B5 11:45Z và B8 00:30Z khớp chuẩn trên khung 15m/1h/4h và 3m/9m/1h); kiểm toán Parity 24h toàn hệ thống đạt LOGIC_PARITY_ALERT = 0.
- Cấu hình chốt (effective_runtime): B5=`1ff3c55c4358fff4`, B8=`72b12d4500c86051`

## 2026-12-25 07:48 UTC — [plateau] Kiểm định Plateau 6 cửa sổ cho B4, B7, B9, B11 — Giữ nguyên cấu hình tại tâm bình nguyên (B4, B7, B9, B11) — `REJECTED`
- ID: `rj_20261225T074815Z_6bcad1` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-08`
- Giả thuyết: Kiểm tra các biến thể lân cận trên B4 (lookback, overshoot, stretch, ob_room, RR), B7 (buffer, max_chase, pool_score, ob_room, RR), B9 (lookback, box_width, max_chase, ob_room, setup_stretch) và B11 (tf_arch, disp_mult, buffer, max_chase, max_sl_atr, max_mss_body, ob_room).
- Tham số kiểm định: `B4 (29 điểm), B7 (23 điểm), B9 (26 điểm), B11 (39 điểm) trên 6 cửa sổ 2026`
- Artifacts: `scratch/btc_research/phase2_6window_plateau_report.json`, `scratch/btc_research/phase3_6window_verify.json`
- Kết luận: B4 (+8.97R 1Y, HealthySpan=5), B7 (+30.24R 1Y, HealthySpan=6) và B9 (+25.74R 1Y PF=1.92 DD=3.44R, HealthySpan=6) đã nằm đúng tâm Plateau (mọi biến thể chỉ đạt EffSpan 1..2 < 3). Trên B11 (+33.74R 1Y, +32.36R OOS H1), nới max_sl_atr (3.2..4.5) làm giảm -4.53R Aug15 do neo 50% CE + sl_min=420 đã đủ bảo vệ; disp_mult=0.65 chỉ đạt Span=2 < 3 và âm 45d (-0.6R) nên bác bỏ để chống overfit.
- Cấu hình chốt (effective_runtime): B11=`6ea02f34d5e6ffb8`, B4=`86b9360dc3aa90ad`, B7=`fa16a5088048a5c1`, B9=`0ce151d33372e6bb`

## 2026-12-25 08:04 UTC — [config_change] Hạ chế độ LIVE -> PAPER cho B6, B10, B11 theo phán quyết Graduation Gate (giữ khóa an toàn B2 đang mở lệnh 183744137) (B6, B10, B11) — `ADOPTED`
- ID: `rj_20261225T080428Z_18bcfa` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-08`
- Giả thuyết: Chuyển B6 (n=9 < 15), B10 (n=9 < 15) và B11 (PF=1.03, MaxDD=11.76R > 6.50R) sang PAPER cô lập theo duyệt của người dùng để bảo vệ vốn thật và ủ mẫu; B2 giữ LIVE tạm thời do đang có vị thế MT5 mở #183744137 (Open-Position Lock).
- Tham số kiểm định: `live_mode: true -> false trên B6, B10, B11`
- Tham số được chứng minh: `B6.live_mode=False; B10.live_mode=False; B11.live_mode=False`
- Artifacts: `scratch/btc_research/final_ab_and_graduation.json`
- Kết luận: Đã chuyển B6, B10, B11 sang PAPER đồng bộ trên SQLite và configs/flows_seed.json (0 vị thế mở). Riêng B2 vừa khớp lệnh BUY MT5 #183744137 lúc 15:00 VN nên giữ khóa Open-Position Lock (không đổi sang PAPER khi lệnh đang mở).
- Cấu hình chốt (effective_runtime): B10=`239ff19bee06d8ac`, B11=`6ea02f34d5e6ffb8`, B6=`fbe95761cf4a804b`

## 2026-12-25 15:18 UTC — [rnd] Boss AI Multi-Source Context Enrichment, Adaptive Rubric & Replay/MCP Harness (ALL) — `ADOPTED`
- ID: `rj_20261225T151827Z_c751e9` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-08`
- Giả thuyết: Bổ sung POI OB/FVG/Breaker/Unicorn, Dealing Range, khung Micro 1m/5m, Session Killzone, Lịch tin sắp tới, SMT liên thị trường, Binance OI/Funding/Taker & CFTC COT PIT cùng kế hoạch watch_plan và thang điểm Adaptive giúp gỡ bỏ điểm mù ngữ cảnh và trần 94 điểm của Boss AI.
- Tham số kiểm định: `poi_zones, dealing_range, micro_tf, session_context, intermarket_smt, binance_cot_pit, adaptive_positioning_rubric, watch_plan`
- Tham số được chứng minh: `boss_context_v2=enabled,enable_external_positioning=true,adaptive_rubric=2_archetypes`
- Số liệu: `{"historical_events": 14, "before_completeness_pct": 44.4, "after_completeness_pct": 100.0, "poi_coverage_pct": 100.0, "micro_tf_coverage_pct": 100.0, "smt_hits": 7}`
- Kết luận: Độ phủ ngữ cảnh PIT trên 14 ca thực tế tăng lên 100% (100% có POI & Micro TF, 7/14 phát hiện SMT); bổ sung CLI tools/boss_review_harness.py và 3 MCP tools radartrading_boss_*.
- Cấu hình chốt (effective_runtime): B1=`03ddb756c9b7da99`, B10=`239ff19bee06d8ac`, B11=`6ea02f34d5e6ffb8`, B2=`835420e5db9d5427`, B3=`aec2098dbc6b690c`, B4=`86b9360dc3aa90ad`, B5=`1ff3c55c4358fff4`, B6=`fbe95761cf4a804b`, B7=`fa16a5088048a5c1`, B8=`72b12d4500c86051`, B9=`0ce151d33372e6bb`, E1=`8c8ea89a8f71aed5`, E2=`4386aba2671444cc`, E3=`bc67d810be0d5de2`, G1=`9bac5cb2c7d47cd1`, G2=`618cdfe2e89fb95b`, G4=`4210c5bde43c61a8`, J1=`03f3d80569e89266`, O1=`157d9bfad445fbd9`, O2=`41c276ab052340c8`, O3=`51f127fe93b8f8da`, T1=`8b34c4b14b7285e2`, X1=`e2b2c7604937723b`, X10=`09484fad3298eb5b`, X2=`934e054b74a629f8`, X3=`b25f6d5b06981af4`, X4=`478372d3aafe895c`, X5=`e54febacedb16f31`, X6=`d23087addc300acd`, X7=`cf7a94710275e15e`, X8=`4ef9143551ffd04d`, X9=`aa22d20c42968c3e`

## 2026-12-25 16:08 UTC — [plateau] Khởi chạy quét Plateau & Marginal Value khiên Opposing HTF OB Room + Setup EMA21 Stretch (B2,B4,B5,B7) (B2, B4, B5, B7) — `IN_PROGRESS`
- ID: `rj_20261225T160811Z_d20003` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-08`
- Giả thuyết: Kiểm định vùng phẳng (>=3 điểm) và đóng góp biên của min_opposing_htf_ob_room_r (1H/4H) và max_setup_e21_stretch_atr trên B2, B4, B5, B7 qua 6 cửa sổ Tick-Exact 2026 để giảm bệnh lý GIVEBACK_OPPOSING_BARRIER
- Tham số kiểm định: `min_opposing_htf_ob_room_r [0.45..1.30], max_setup_e21_stretch_atr [1.00..2.50], 2D combo B2`
- Artifacts: `scratch/btc_ob_stretch_rnd/run_experiment.py`
- Kết luận: Đang chạy ProcessPoolExecutor 4 luồng theo flow trên MmapBundle Aug15 & Full 1Y-2026.
- Cấu hình chốt (effective_runtime): B2=`835420e5db9d5427`, B4=`86b9360dc3aa90ad`, B5=`1ff3c55c4358fff4`, B7=`fa16a5088048a5c1`

## 2026-12-25 16:33 UTC — [plateau] B2 Opposing HTF OB Room 0.87R Plateau Center Adopted (5/5 Anti-Overfit Gates) (B2) — `ADOPTED`
- ID: `rj_20261225T163337Z_86cbb2` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-08`
- Giả thuyết: Lệnh EMA21 Pullback 15m/1h/4h trên B2 đâm trực diện vào Order Block nguyên vẹn 1H/4H ngược chiều với khoảng hở < 0.87R bị hấp thụ thanh khoản tổ chức trước mốc +1.20R BE rồi đảo chiều cắn SL
- Tham số kiểm định: `B2.min_opposing_htf_ob_room_r in [0.55,0.70,0.80,0.84,0.87,0.90,0.93,0.96,1.00,1.15,1.30]`
- Tham số được chứng minh: `B2.min_opposing_htf_ob_room_r=0.87`
- Số liệu: `{"aug15": {"baseline": {"n": 97, "net_r": 20.38, "pf": 1.45, "wr_pct": 46.4, "mdd_r": 8.31, "h1_r": 2.51, "h2_r": 17.88}, "candidate": {"n": 87, "net_r": 27.77, "pf": 1.73, "wr_pct": 50.6, "mdd_r": 6.98, "h1_r": 8.93, "h2_r": 18.84}, "delta_net_r": 7.39, "delta_mdd_r": -1.33, "rejected": {"saved_sl": 10, "clipped_win": 5, "exp_r": -0.148}, "plateau_span": 7}, "recent_45d": {"baseline": {"n": 36, "net_r": 14.01, "pf": 2.0}, "candidate": {"n": 33, "net_r": 14.97, "pf": 2.15}, "delta_net_r": 0.96}, "full_1y_2026": {"baseline": {"n": 294, "net_r": 20.23, "pf": 1.13, "wr_pct": 41.8, "mdd_r": 18.89, "h1_r": 4.7, "h2_r": 15.53, "buy_net_r": -12.29}, "candidate": {"n": 268, "net_r": 33.47, "pf": 1.25, "wr_pct": 44.0, "mdd_r": 15.36, "h1_r": 5.8, "h2_r": 27.67, "buy_net_r": 2.43}, "delta_net_r": 13.24, "delta_mdd_r": -3.53, "rejected": {"saved_sl": 27, "clipped_win": 16, "exp_r": -0.022}, "plateau_span": 3, "plateau_range": [0.84, 0.87, 0.9]}, "blind_oos_h1_2026": {"baseline": {"net_r": -0.16, "pf": 1.0}, "candidate": {"net_r": 5.7, "pf": 1.06}, "delta_net_r": 5.86}}`
- Artifacts: `scratch/btc_ob_stretch_rnd/report.json`, `scratch/btc_ob_stretch_rnd/b2_fine_plateau.json`, `scratch/btc_ob_stretch_rnd/manifests/aug15/B2/B2_fine_ob_02.json`, `scratch/btc_ob_stretch_rnd/manifests/full1y/B2/B2_fine_ob_02.json`
- Kết luận: Áp dụng B2.min_opposing_htf_ob_room_r=0.87 (tâm bình nguyên [0.84..0.90], span>=3 trên cả Aug15 và Full 1Y-2026): Aug15 +20.38R->+27.77R (+7.39R, PF 1.45->1.73, MaxDD 8.31R->6.98R, RejExp=-0.148R), Full 1Y +20.23R->+33.47R (+13.24R, PF 1.13->1.25, MaxDD 18.89R->15.36R, RejExp=-0.022R), Blind OOS H1 -0.16R->+5.70R (+5.86R). Chặn trực tiếp lệnh Live #163443085 đụng Bearish 1H OB.
- Cấu hình chốt (effective_runtime): B2=`edbed23245783ecc`
- Khóa thay đổi so với snapshot trước: B2: min_opposing_htf_ob_room_r

## 2026-12-25 16:33 UTC — [plateau] Rejected max_setup_e21_stretch_atr on B2/B4/B7 and OB Room Modifications on B4/B5/B7 (B2, B4, B5, B7) — `REJECTED`
- ID: `rj_20261225T163341Z_9791ea` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-08`
- Giả thuyết: Kiểm định trần dãn EMA21 khung Setup (max_setup_e21_stretch_atr) trên B2/B4/B7 và thay đổi ngưỡng min_opposing_htf_ob_room_r trên B4 (0.60), B5 (None), B7 (0.90)
- Tham số kiểm định: `B2/B4/B7.max_setup_e21_stretch_atr=[1.0..2.5]; B4.min_opposing_htf_ob_room_r=[0.75..1.20]; B5.min_opposing_htf_ob_room_r=[0.55..1.15]; B7.min_opposing_htf_ob_room_r=[0.70..1.30]; B2 combo ob_room+setup_stretch`
- Số liệu: `{"B2_setup_e21_stretch": {"grid": [1.3, 1.5, 1.7, 1.9, 2.15, 2.4], "span_aug": 0, "span_1y": 0, "rej_exp_aug_range": [0.146, 0.461], "combo_marginal_value_aug": [-5.71, -1.44]}, "B7_setup_e21_stretch": {"grid": [1.4, 1.6, 1.8, 2.0, 2.25, 2.5], "span_aug": 0, "span_1y": 0, "delta_aug_range": [-12.9, -0.45], "delta_1y_range": [-25.44, -2.87], "rej_exp_aug_range": [0.231, 0.631]}, "B4_setup_e21_stretch": {"grid": [1.0, 1.2, 1.4, 1.6, 1.85, 2.1], "span_aug": 2, "span_1y": 2, "verdict": "FAILED_PLATEAU_SPAN_LT_3"}, "B7_ob_room_change": {"baseline_0.90_1y": 29.24, "grid": [0.7, 0.8, 1.0, 1.15, 1.3], "delta_1y_range": [-5.49, -0.31]}, "B4_ob_room_raise": {"baseline_0.60_aug": 6.42, "grid": [0.75, 0.9, 1.05, 1.2], "delta_aug_range": [-2.04, -1.04], "rej_exp_aug_range": [0.34, 1.411]}, "B5_ob_room_add": {"baseline_none_aug": 4.92, "grid": [0.55, 0.7, 0.85, 1.0, 1.15], "delta_aug_range": [-5.09, -1.73], "rej_exp_aug_range": [0.566, 0.885]}}`
- Artifacts: `scratch/btc_ob_stretch_rnd/report.json`, `scratch/btc_ob_stretch_rnd/b2_fine_plateau.json`
- Kết luận: Bác bỏ nối thêm max_setup_e21_stretch_atr vào B2/B4/B7 (RejExp > 0, cắt mất sóng Parabolic Momentum Extension; Marginal Value khi ghép với B2 ob_room âm -1.44R..-5.71R; B4 span=2<3) và giữ nguyên min_opposing_htf_ob_room_r hiện hành của B7 (0.90 đã ở đỉnh 1Y +29.24R), B4 (0.60), B5 (None). Dọn tham số thừa max_setup_e21_stretch_atr trong chữ ký backtest_liq_flip_retest_flow.
- Cấu hình chốt (effective_runtime): B2=`edbed23245783ecc`, B4=`86b9360dc3aa90ad`, B5=`1ff3c55c4358fff4`, B7=`fa16a5088048a5c1`

## 2026-12-25 20:24 UTC — [parity_investigation] Backtest Lookahead Elimination and 1:1 Live-Parity Hardening (ALL) — `ADOPTED`
- ID: `rj_20261225T202443Z_bac636` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-08`
- Giả thuyết: Loại bỏ toàn bộ các điểm rò rỉ tương lai (look-ahead) fallback về daily_liquidity_map.json, sửa bug ẩn ở RSI/MaxDD/resampling/Pre-News/tie-breaker và đồng bộ 1:1 vòng đời SL/BE/Extension/Defensive Lock + trượt giá gap SL giữa Live và Backtest.
- Tham số kiểm định: `backtest_live_parity, tuning_build_dataset, portfolio_replay, vector_core, map_plan_archive, indicators`
- Tham số được chứng minh: `0 live-map fallback lookahead; MT5 Stop-Market SL gap slippage; SL monotonicity & same-tick NEAR_TP; causal 15m regime ATR; RSI=100 pure uptrend; MaxDD zero-baseline`
- Artifacts: `scratch/parity_audits/run_20261225T202422Z_e061fcef.json`
- Kết luận: Đã rà soát toàn diện pipeline backtest/tuning/vector_core/replay, vá 15+ lỗi look-ahead, bug ẩn và sai lệch parity 1:1. Kiểm chứng full suite + 14 regression tests mới (pass 100%) và parity_drift_audit 3 ngày đạt PASS (22/22 tick-exact, LOGIC_ALERT=0).
- Cấu hình chốt (effective_runtime): B1=`03ddb756c9b7da99`, B10=`239ff19bee06d8ac`, B11=`6ea02f34d5e6ffb8`, B2=`edbed23245783ecc`, B3=`aec2098dbc6b690c`, B4=`86b9360dc3aa90ad`, B5=`1ff3c55c4358fff4`, B6=`fbe95761cf4a804b`, B7=`fa16a5088048a5c1`, B8=`72b12d4500c86051`, B9=`0ce151d33372e6bb`, E1=`8c8ea89a8f71aed5`, E2=`4386aba2671444cc`, E3=`bc67d810be0d5de2`, G1=`9bac5cb2c7d47cd1`, G2=`618cdfe2e89fb95b`, G4=`4210c5bde43c61a8`, J1=`03f3d80569e89266`, O1=`157d9bfad445fbd9`, O2=`41c276ab052340c8`, O3=`51f127fe93b8f8da`, T1=`8b34c4b14b7285e2`, X1=`e2b2c7604937723b`, X10=`09484fad3298eb5b`, X2=`934e054b74a629f8`, X3=`b25f6d5b06981af4`, X4=`478372d3aafe895c`, X5=`e54febacedb16f31`, X6=`d23087addc300acd`, X7=`cf7a94710275e15e`, X8=`4ef9143551ffd04d`, X9=`aa22d20c42968c3e`

## 2026-12-25 20:37 UTC — [ab_test] OB confirmed_at Causality, Symmetric swing_sweep_div, Breakout Candle Direction and Cross-Pair Volume Parity (X1, B1, G1, B3, G4, O3, X4, B11, X9, B4, B5, B9, O1, T1, X8) — `ADOPTED`
- ID: `rj_20261225T203757Z_2a0ebe` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-08`
- Giả thuyết: Tach SMCZone.confirmed_at (nen pha vo BOS) khoi formed_at (nen goc OB) de chan dem nham retest/mitigation/breaker truoc khi BOS xac nhan; doi xung hoa BUY/SELL o swing_sweep_div; bat buoc nen breakout cung chieu; chuan hoa profit_to_usd theo currency_profit/base.
- Tham số kiểm định: `SMCZone.confirmed_at, swing_sweep_div symmetric BUY/SELL, range_breakout/v_reversal_breakout candle direction, _estimate_position_volume currency_profit/base`
- Tham số được chứng minh: `OB confirmed_at=dts[break_index]; symmetric swing_sweep_div; c>o / c<o breakout acceptance; profit_to_usd parity`
- Số liệu: `{"baseline_60d": {"n": 222, "net_r": 84.94, "tick_pf": 1.98, "tick_wr_pct": 55.8, "sl": 86, "max_dd_pct": 17.09, "b11_net_r": -7.39}, "candidate_60d": {"n": 219, "net_r": 83.45, "tick_pf": 1.99, "tick_wr_pct": 55.6, "sl": 84, "max_dd_pct": 17.09, "b11_net_r": -5.36}}`
- Artifacts: `scratch/ab_open_issues/baseline/run_20261225T203225Z_a5705612.json`, `scratch/ab_open_issues/candidate/run_20261225T203539Z_a5705612.json`
- Kết luận: Kiem chung A/B 60 ngay tren 15 luong (98% tick-exact): tick PF tang 1.98 -> 1.99, giam -2 SL (86 -> 84), B11 cai thien +2.03R (-7.39R -> -5.36R), loai bo 3 lenh retest OB truoc khi BOS xac nhan tren X1/G1; dong bo 1:1 giua app/, backtest_live_parity.py va tuning_build_dataset.py.
- Cấu hình chốt (effective_runtime): B1=`03ddb756c9b7da99`, B11=`6ea02f34d5e6ffb8`, B3=`aec2098dbc6b690c`, B4=`86b9360dc3aa90ad`, B5=`1ff3c55c4358fff4`, B9=`0ce151d33372e6bb`, G1=`9bac5cb2c7d47cd1`, G4=`4210c5bde43c61a8`, O1=`157d9bfad445fbd9`, O3=`51f127fe93b8f8da`, T1=`8b34c4b14b7285e2`, X1=`e2b2c7604937723b`, X4=`478372d3aafe895c`, X8=`4ef9143551ffd04d`, X9=`aa22d20c42968c3e`

## 2026-12-26 04:06 UTC — [parity_investigation] Kiem toan Parity 12h (25/12 23:04 -> 26/12 11:05 VN) (ALL) — `MONITOR`
- ID: `rj_20261226T040606Z_0a2ba4` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-09`
- Giả thuyết: Kiem chung dong bo Live/Paper vs Backtest True Live-Parity trong 12 gio gan nhat
- Tham số kiểm định: `Parity 12h (--since-vn 2026-12-25 23:04 --strict)`
- Artifacts: `scratch/parity_audits/latest_drift.json`
- Kết luận: PASS: 3/3 lenh khop (B1, B2, B6 tren BTCUSDc; cac ma FX/Vang/Index/Dau dong cua cuoi tuan). 2 MATCHED_CLEAN (B2, B6), 1 EXECUTION_COST_DRIFT nhe tren B1 (+0.90R DB vs +1.08R BT, cung chuoi BE1.2R->Part50%->Ext1->TRAIL), 0 LIFECYCLE_DRIFT, 0 LOGIC_PARITY_ALERT. Config hash khop 100%, 0 storage collision. Da va loi import DEFAULT_BOSS_MODEL trong tools/radartrading_ops/boss_ops.py.
- Cấu hình chốt (effective_runtime): B1=`03ddb756c9b7da99`, B10=`239ff19bee06d8ac`, B11=`6ea02f34d5e6ffb8`, B2=`edbed23245783ecc`, B3=`aec2098dbc6b690c`, B4=`86b9360dc3aa90ad`, B5=`1ff3c55c4358fff4`, B6=`fbe95761cf4a804b`, B7=`fa16a5088048a5c1`, B8=`72b12d4500c86051`, B9=`0ce151d33372e6bb`, E1=`8c8ea89a8f71aed5`, E2=`4386aba2671444cc`, E3=`bc67d810be0d5de2`, G1=`9bac5cb2c7d47cd1`, G2=`618cdfe2e89fb95b`, G4=`4210c5bde43c61a8`, J1=`03f3d80569e89266`, O1=`157d9bfad445fbd9`, O2=`41c276ab052340c8`, O3=`51f127fe93b8f8da`, T1=`8b34c4b14b7285e2`, X1=`e2b2c7604937723b`, X10=`09484fad3298eb5b`, X2=`934e054b74a629f8`, X3=`b25f6d5b06981af4`, X4=`478372d3aafe895c`, X5=`e54febacedb16f31`, X6=`d23087addc300acd`, X7=`cf7a94710275e15e`, X8=`4ef9143551ffd04d`, X9=`aa22d20c42968c3e`

## 2026-12-26 09:52 UTC — [rnd] Khoi chay R&D Tuan 2: Silver Bullet, OTE+POI Confluence, Intermarket SMT (XAU & BTC) (X9, X10, B11) — `IN_PROGRESS`
- ID: `rj_20261226T095214Z_dc2f8c` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-09`
- Giả thuyết: Kiem dinh Zero-Lookahead Tick-Exact Live-Parity va Plateau 5 cua so cho 3 chien luoc Backlog Tuan 2 (ICT Silver Bullet, OTE 0.618-0.79 + POI Confluence, SMT Divergence USDX/EUR/USTEC) tren XAUUSDc va BTCUSDc
- Tham số kiểm định: `silver_bullet (3m/5m, ldn_nyam_60m/90m/nypm, disp_fvg/retest_fvg); ote_confluence (5m/15m, leg_atr 1.5..3.0, ob_room); smt_divergence (USDX_SYNTH, EURUSDc, USTECc)`
- Artifacts: `scratch/week2_smc_rnd/week2_engine.py`, `scratch/week2_smc_rnd/run_week2_experiments.py`
- Kết luận: Dang chay quet luoi Live-Parity tren MmapBundle XAUUSDc (2025-08..2026-12) va BTCUSDc (2026-01..2026-12).
- Cấu hình chốt (effective_runtime): B11=`6ea02f34d5e6ffb8`, X10=`09484fad3298eb5b`, X9=`aa22d20c42968c3e`

## 2026-12-26 10:48 UTC — [plateau] Hoan tat R&D Tuan 2: Chot 2 ung vien thang Plateau XAU Silver Bullet (X11) & BTC OTE+POI (B12) (X9, X10, B11) — `MONITOR`
- ID: `rj_20261226T104828Z_918d07` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-09`
- Giả thuyết: XAU Silver Bullet (5m/1h/4h, 03:00-04:30 & 09:30-11:00 NY DST, prior_raid + disp_fvg) va BTC OTE 0.618-0.79 + POI Confluence (5m/15m/1h, align_setup=True) dat ky vong duong ben vung tren 100% Tick-Exact da cua so va trung lenh < 25%
- Tham số kiểm định: `273 runs: SB window_mode/raid_mode/entry_mode/disp_mult[0.30..0.68]/rr[1.4..2.0]; OTE tf/min_leg_atr[1.5..3.0]/disp_mult[0.35..0.65]/rr[1.45..2.0]/ob_room`
- Số liệu: `{"XAU_SilverBullet_5m1h4h": {"unfiltered_no_raid_1y": {"n": 207, "net_r": -6.91, "pf": 0.94, "mdd_r": 25.6}, "proposed_1y": {"n": 50, "net_r": 17.59, "pf": 1.85, "wr_pct": 56.0, "mdd_r": 4.12, "buy_r": 6.87, "sell_r": 10.72, "h1_r": 4.83, "h2_r": 12.77, "oos25_r": 5.5, "oosh1_r": 6.5, "aug15_r": 11.0, "r45d_r": 3.3}, "ablation": {"saved_sl": 97, "clipped_win": 56, "rej_exp_r": -0.155}, "plateau_spans": {"disp": 6, "rr": 6}, "max_overlap_pct": 20.0}, "BTC_OTE_5m15m1h": {"wide_pullback_1y": {"n": 147, "net_r": 18.36, "pf": 1.25, "wr_pct": 45.6, "mdd_r": 7.84}, "proposed_disp042_1y": {"n": 24, "net_r": 15.08, "pf": 3.43, "wr_pct": 62.5, "mdd_r": 2.11, "buy_r": 9.55, "sell_r": 5.52, "h1_r": 2.77, "h2_r": 12.3, "oosh1_r": 6.8, "aug15_r": 8.0, "r45d_r": 3.6}, "ablation": {"saved_sl": 67, "clipped_win": 55, "rej_exp_r": 0.047}, "plateau_spans": {"leg": 6, "disp": 5, "rr": 6}, "max_overlap_pct": 18.2}}`
- Artifacts: `scratch/week2_smc_rnd/week2_rnd_report.json`, `scratch/week2_smc_rnd/manifests/sb_xau_2.json`, `scratch/week2_smc_rnd/manifests/ote_btc_1.json`
- Kết luận: XAU Silver Bullet (5m/1h/4h, ldn_nyam_90m, prior_raid, disp=0.45, rr=1.6) vuot 5/5 cong chong overfit (+17.59R 1Y, PF=1.85, DD=4.12R, RejExp=-0.155R, Span 6/6, Overlap<=20%). BTC OTE+POI (5m/15m/1h, align_setup=True, leg=1.8, disp=0.42, rr=1.6) dat PF=3.43, WR=62.5%, DD=2.11R, +15.08R 1Y, Span 5..6, Overlap<=18.2% (nen nhieu so voi wide pullback PF 1.25->3.43, DD 7.84R->2.11R, RejExp=+0.047R). Cho nguoi dung duyet dua vao app/ & Paper.
- Cấu hình chốt (effective_runtime): B11=`6ea02f34d5e6ffb8`, X10=`09484fad3298eb5b`, X9=`aa22d20c42968c3e`

## 2026-12-26 10:48 UTC — [rnd] Bac bo Standalone Intermarket SMT Divergence (XAU/BTC), XAU OTE va BTC Silver Bullet prior_raid (X9, X10, B11) — `REJECTED`
- ID: `rj_20261226T104831Z_c3e843` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-09`
- Giả thuyết: Kiem dinh Standalone SMT Divergence (XAU vs USDX_SYNTH/EURUSDc/GBPUSDc va BTC vs USTECc), OTE tren XAUUSDc, va Silver Bullet prior_raid tren BTCUSDc
- Tham số kiểm định: `SMT XAU 5m/15m & 15m/1h vs USDX_SYNTH/EURUSDc/2of3; SMT BTC vs USTECc NY 13-21Z; OTE XAU 5m/15m/1h & 15m/1h/4h; SB BTC prior_raid`
- Số liệu: `{"SMT_XAU_best_1y": {"n": 21, "net_r": 0.02, "pf": 1.0, "oosh1_r": -1.3, "oos25_r": -3.7, "plateau_spans": [1, 0, 0]}, "SMT_BTC_range_1y": {"net_r_min": -36.35, "net_r_max": -4.56, "pf_max": 0.88}, "OTE_XAU_best_1y": {"n": 34, "net_r": -1.21, "pf": 0.94}, "SB_BTC_ablation": {"rej_exp_r": 0.07, "r45d_r": -1.7}}`
- Artifacts: `scratch/week2_smc_rnd/week2_rnd_report.json`, `scratch/week2_smc_rnd/manifests/smt_xau_1.json`
- Kết luận: Bac bo Standalone SMT Divergence tren ca XAU (PF<=1.00, Span=0..1, phan ky gia khi USD va Vang cung tang risk-off) va BTC vs USTECc (-4.56R..-36.35R do lech pha crypto/equity); giu SMT lam tin hieu ngu canh trong Boss AI. Bac bo OTE tren XAU (-1.21R..-5.19R do Vang trend hoi nong) va SB prior_raid tren BTC (RejExp=+0.070R, 45d=-1.7R).
- Cấu hình chốt (effective_runtime): B11=`6ea02f34d5e6ffb8`, X10=`09484fad3298eb5b`, X9=`aa22d20c42968c3e`

## 2026-12-26 11:34 UTC — [config_change] Trien khai luong Paper X11 (XAU ICT Silver Bullet) va B12 (BTC OTE 0.62-0.79 + POI Confluence) (X11, B12) — `ADOPTED`
- ID: `rj_20261226T113421Z_e3bb2e` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-09`
- Giả thuyết: Mo rong danh muc tu 32 len 34 luong ngang hang voi X11 (5m/1h/4h, 03:00-04:30 & 09:30-11:00 NY DST, prior_raid + disp_fvg) va B12 (5m/15m/1h, align_setup=True, min_leg_atr=1.8, OTE 0.618-0.79 n POI) o che do u PAPER co lap
- Tham số kiểm định: `X11 disp_mult[0.30..0.68], rr[1.4..2.0], window_mode, raid_mode; B12 min_leg_atr[1.5..3.0], disp_mult[0.35..0.65], rr[1.45..2.0]`
- Tham số được chứng minh: `X11: poi_kind=silver_bullet,tf=5min/1h/4h,disp=0.45,buf=0.55,rr=1.60,live_mode=False; B12: poi_kind=ote_confluence,tf=5min/15min/1h,align_setup=True,disp=0.42,buf=0.75,rr=1.60,live_mode=False`
- Số liệu: `{"X11_SilverBullet_1Y": {"baseline_unfiltered_no_raid": {"n": 207, "net_r": -6.91, "pf": 0.94, "mdd_r": 25.6}, "adopted": {"n": 50, "net_r": 17.59, "pf": 1.85, "wr_pct": 56.0, "mdd_r": 4.12, "buy_r": 6.87, "sell_r": 10.72, "h1_r": 4.83, "h2_r": 12.77, "oos25_r": 5.5, "oosh1_r": 6.5, "aug15_r": 11.0, "r45d_r": 3.3}, "ablation": {"saved_sl": 97, "clipped_win": 56, "rej_exp_r": -0.155}, "plateau_spans": {"disp_mult": 6, "primary_rr": 6}, "max_overlap_pct": 20.0}, "B12_OTE_Confluence_1Y": {"baseline_wide_pullback": {"n": 147, "net_r": 18.36, "pf": 1.25, "wr_pct": 45.6, "mdd_r": 7.84}, "adopted": {"n": 24, "net_r": 15.08, "pf": 3.43, "wr_pct": 62.5, "mdd_r": 2.11, "buy_r": 9.55, "sell_r": 5.52, "h1_r": 2.77, "h2_r": 12.3, "oosh1_r": 6.8, "aug15_r": 8.0, "r45d_r": 3.6}, "ablation": {"saved_sl": 67, "clipped_win": 55, "rej_exp_r": 0.047}, "plateau_spans": {"min_leg_atr": 6, "disp_mult": 5, "primary_rr": 6}, "max_overlap_pct": 18.2}}`
- Artifacts: `scratch/week2_smc_rnd/week2_rnd_report.json`, `scratch/week2_smc_rnd/manifests/sb_xau_2.json`, `scratch/week2_smc_rnd/manifests/ote_btc_1.json`
- Kết luận: Da trien khai dong bo 1:1 X11 va B12 (PAPER) tren app/smc_strategy.py, app/experimental_flows.py, configs/flows_seed.json, scripts/backtest_live_parity.py, pipeline tuning, monthly audit va Web UI theo duyet cua nguoi dung.
- Cấu hình chốt (effective_runtime): B12=`358546ccb0e4272a`, X11=`84fbd2b388d1f9de`

## 2026-12-26 11:39 UTC — [ab_test] Xac nhan CLI backtest_live_parity 45d & Full Test Suite 882/882 cho X11 va B12 (PAPER) (X11, B12) — `ADOPTED`
- ID: `rj_20261226T113948Z_5202f3` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-09`
- Giả thuyết: X11 (silver_bullet 5m/1h/4h) va B12 (ote_confluence 5m/15m/1h) chay khop 1:1 tren CLI scripts/backtest_live_parity.py (100% Tick-Exact) va pass toan bo 882 unit tests he thong
- Tham số kiểm định: `CLI backtest_live_parity.py --symbols XAUUSDc,BTCUSDc --flows X11,B12 --days 45; unittest discover 882 tests`
- Tham số được chứng minh: `X11: poi_kind=silver_bullet,tf=5min/1h/4h,disp=0.45,buf=0.55,rr=1.60,live_mode=False; B12: poi_kind=ote_confluence,tf=5min/15min/1h,align_setup=True,disp=0.42,buf=0.75,rr=1.60,live_mode=False`
- Artifacts: `data/backtest_runs/run_20261226T113217Z_b4934751.json`, `scratch/week2_smc_rnd/week2_rnd_report.json`
- Kết luận: CLI 45d Live-Parity dat 12/12 lenh 100% Tick-Exact (X11 n=6 WR=66.7% PF=1.81 Net=+1.68R; B12 n=6 WR=66.7% PF=5.42 DD=1.01R Net=+4.45R; Portfolio Net=+6.13R PF=3.00 MaxDD=4.06%). Full test suite pass 882/882 tests, 0 storage collision, config_hash MATCH.
- Cấu hình chốt (effective_runtime): B12=`358546ccb0e4272a`, X11=`84fbd2b388d1f9de`

## 2026-12-26 12:33 UTC — [deep_audit] Khoi chay kiem dinh Graduation Gate (Aug15 & Full 1Y) cho X11 va B12 (X11, B12) — `IN_PROGRESS`
- ID: `rj_20261226T123302Z_e95ce0` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-09`
- Giả thuyết: Danh gia du tieu chuan PROMOTE_TO_LIVE hay KEEP_PAPER cho X11 (silver_bullet) va B12 (ote_confluence) tren CLI backtest_live_parity.py chinh thuc
- Tham số kiểm định: `Aug15 (2026-08-15..nay) va Full 1Y (2026-01-01..nay) + evaluate_graduation_gates + entry_autopsy`
- Kết luận: Dang chay song song 2 cua so backtest_live_parity.py chinh thuc cho X11 va B12.
- Cấu hình chốt (effective_runtime): B12=`358546ccb0e4272a`, X11=`84fbd2b388d1f9de`

## 2026-12-26 12:40 UTC — [deep_audit] Backtest Graduation Gate Audit for X11 and B12 Live Promotion Decision (X11, B12) — `MONITOR`
- ID: `rj_20261226T124030Z_565aa3` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-09`
- Giả thuyết: Evaluate X11 (XAU Silver Bullet) and B12 (BTC OTE+POI) across Aug15 and Full 1Y-2026 True Live-Parity backtests, entry_autopsy X-Ray, and Graduation Gates (min_trades=15, PF>=1.30, MaxDD<=6.5R, Tick=100%, SL Drift STABLE) to advise PAPER vs LIVE
- Tham số kiểm định: `X11(silver_bullet 5m/1h/4h disp=0.45 buf=0.55 rr=1.60 sl=10..22 tp=15..34); B12(ote_confluence 5m/15m/1h align=True disp=0.42 buf=0.75 rr=1.60 sl=420..1000 tp=672..1750)`
- Artifacts: `scratch/graduation_x11_b12/aug15/run_20261226T123411Z_b4934751.json`, `scratch/graduation_x11_b12/full1y/run_20261226T123612Z_b4934751.json`
- Kết luận: Aug15: X11 PASSES 7/7 PROMOTE_TO_LIVE (n=20, WR=70.0%, PF=2.81, MaxDD=2.06R, Net=+11.03R, 100% Tick, STABLE); B12 PASSES 6/7 (n=13<15 -> KEEP_PAPER on Aug15 window, WR=61.5%, PF=3.76, MaxDD=2.11R, Net=+8.61R, 100% Tick, STABLE). Full 1Y-2026: BOTH X11 (n=50, WR=56.0%, PF=1.85, MaxDD=4.12R, Net=+17.59R, STABLE) and B12 (n=24, WR=62.5%, PF=3.43, MaxDD=2.11R, Net=+15.08R, STABLE) PASS 7/7 PROMOTE_TO_LIVE gates. Holding live_mode=False awaiting user decision.
- Cấu hình chốt (effective_runtime): B12=`358546ccb0e4272a`, X11=`84fbd2b388d1f9de`

## 2026-12-27 00:30 UTC — [parity_investigation] Deep Parity Fix: Align backtest setup_df 300-bar window and PIT external pool snapshot cache (B11, B2) — `ADOPTED`
- ID: `rj_20261227T003057Z_71cac3` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-10`
- Giả thuyết: B11 DB_ONLY_UNEXPLAINED alert caused by backtest_experimental_poi_flow slicing setup_df to 120 bars vs Runtime 300 bars, and hourly external pool cache bc//3600 causing 55-min stale window.
- Tham số kiểm định: `setup_df window 120->300 in backtest_experimental_poi_flow; snapshot_pos_at(at_ts) cache key for external liquidity pools`
- Tham số được chứng minh: `setup_df=300 bars; snapshot_pos_at cache key; parity_drift_audit --strict PASS (LOGIC_ALERT=0)`
- Artifacts: `scratch/deep_audit/b11_b2_parity.json`
- Kết luận: Aligned backtest_experimental_poi_flow setup_df window to 300 bars matching Runtime and fixed hourly external liquidity pool cache key using MapPlanArchiveIndex.snapshot_pos_at. Re-running parity_drift_audit --run-backtest --days 3 --flows B11,B2 --strict returned PASS with CLEAN=3, COST=0, LIFECYCLE=1, DATA_GATE=1, LOGIC_ALERT=0.
- Cấu hình chốt (effective_runtime): B11=`6ea02f34d5e6ffb8`, B2=`edbed23245783ecc`

## 2026-12-27 00:37 UTC — [deep_audit] 45-Day Deep Research Backtest Audit Across All 34 Flows (ALL) — `MONITOR`
- ID: `rj_20261227T003742Z_04c720` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-10`
- Giả thuyết: Audit full 34-flow portfolio on 45-day True Live-Parity (97% tick-exact) after fixing B11 setup_df 300-bar window and PIT external pool cache.
- Tham số kiểm định: `Current SSOT 34-flow configuration (effective_runtime)`
- Artifacts: `scratch/deep_research_all_flows/run_20261227T003600Z_504335f4.json`, `scratch/deep_research_all_flows/autopsy_weak_flows.json`, `scratch/deep_research_all_flows/graduation_45d.json`
- Kết luận: Portfolio 45d True Live-Parity: n=376 (97% tick-exact: n=365, WR=57.5%, PF=1.97, Net=+140.99R; Total Net=+143.29R, Realized MaxDD=16.99%). 27/34 flows positive, 1 zero-trade (E1), 6 negative (B11 -3.64R n=46 DD=10.26R, J1 -1.19R n=3, B10 -0.61R n=3, O1 -0.40R n=7, B4 -0.17R n=11 CREEPING_SL_ALERT, T1 -0.10R n=16 CREEPING_SL_ALERT). Top R&D priority: B11 find_unicorn_zones mitigation/proximity filter and B4/T1 tail SL creep.
- Cấu hình chốt (effective_runtime): B1=`03ddb756c9b7da99`, B10=`239ff19bee06d8ac`, B11=`6ea02f34d5e6ffb8`, B12=`358546ccb0e4272a`, B2=`edbed23245783ecc`, B3=`aec2098dbc6b690c`, B4=`86b9360dc3aa90ad`, B5=`1ff3c55c4358fff4`, B6=`fbe95761cf4a804b`, B7=`fa16a5088048a5c1`, B8=`72b12d4500c86051`, B9=`0ce151d33372e6bb`, E1=`8c8ea89a8f71aed5`, E2=`4386aba2671444cc`, E3=`bc67d810be0d5de2`, G1=`9bac5cb2c7d47cd1`, G2=`618cdfe2e89fb95b`, G4=`4210c5bde43c61a8`, J1=`03f3d80569e89266`, O1=`157d9bfad445fbd9`, O2=`41c276ab052340c8`, O3=`51f127fe93b8f8da`, T1=`8b34c4b14b7285e2`, X1=`e2b2c7604937723b`, X10=`09484fad3298eb5b`, X11=`84fbd2b388d1f9de`, X2=`934e054b74a629f8`, X3=`b25f6d5b06981af4`, X4=`478372d3aafe895c`, X5=`e54febacedb16f31`, X6=`d23087addc300acd`, X7=`cf7a94710275e15e`, X8=`4ef9143551ffd04d`, X9=`aa22d20c42968c3e`

## 2026-12-27 01:28 UTC — [ab_test] Backtest-First A/B + Plateau: find_unicorn_zones FVG mitigation & temporal gap (B11, X9) — `REJECTED`
- ID: `rj_20261227T012833Z_ebb1be` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-10`
- Giả thuyết: Filtering out body-closed FVG and enforcing max_gap_bars between Breaker and FVG in find_unicorn_zones might cut noisy B11 losses.
- Tham số kiểm định: `unmit_only; unmit_gap60; unmit_gap48; unmit_gap36; unmit_gap24`
- Artifacts: `scratch/deep_research_all_flows/ab_smc_logic_audit.json`
- Kết luận: 60d True Live-Parity A/B on B11+X9: Baseline n=73 Net=+7.72R PF=1.19 (B11 -6.59R, X9 +14.32R PF=5.76). All 5 candidates failed anti-overfit gates with positive Rejected Expectancy (+0.164R..+0.444R) and destroyed X9 (+14.32R -> +0.83R..+4.06R): unmit_only -6.00R, gap60 -1.54R, gap48 -4.73R, gap36 -2.41R, gap24 -5.33R. Kept find_unicorn_zones unchanged.
- Cấu hình chốt (effective_runtime): B11=`6ea02f34d5e6ffb8`, X9=`aa22d20c42968c3e`

## 2026-12-27 01:28 UTC — [ab_test] Backtest-First Fix: find_silver_bullet_zones Monday London prior-session boundary (X11) — `ADOPTED`
- ID: `rj_20261227T012836Z_469ea9` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-10`
- Giả thuyết: Restricting Monday LDN Killzone prior-day bars to latest prev_ord < day_id and starting overnight Asian session at 18:00 NY (sub_mins >= 1080) prevents Friday evening bars from polluting Monday Asian range.
- Tham số kiểm định: `latest_prev_ord + sub_mins >= 1080`
- Tham số được chứng minh: `latest_prev_ord + sub_mins >= 1080 (60d X11 100% tick-exact: n=9, Net=+5.91R, PF=3.86, WR=77.8%, 0 regression)`
- Artifacts: `scratch/deep_research_all_flows/ab_smc_logic_audit.json`
- Kết luận: Applied calendar-boundary fix in app/smc_strategy.py::find_silver_bullet_zones (shared 1:1 by Runtime and Backtest). Verified 0 regression on 60d X11 True Live-Parity (n=9, Net=+5.91R, PF=3.86, WR=77.8%, DD=2.06R).
- Cấu hình chốt (effective_runtime): X11=`84fbd2b388d1f9de`

## 2026-12-27 01:28 UTC — [ab_test] Backtest-First A/B: find_ict_2022_zones directional reclaim & FVG mitigation (X10) — `REJECTED`
- ID: `rj_20261227T012840Z_de8ead` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-10`
- Giả thuyết: Including bar[-1] in sweep, requiring directional close and unmitigated FVG in find_ict_2022_zones might improve X10 PF.
- Tham số kiểm định: `sweep_incl_last + directional_close + unmitigated_fvg`
- Artifacts: `scratch/deep_research_all_flows/ab_smc_logic_audit.json`
- Kết luận: 60d True Live-Parity A/B on X10 (100% tick-exact): Baseline n=20 Net=+7.00R PF=1.75 WR=50.0% H1=+2.76R H2=+4.24R vs Candidate n=13 Net=+1.05R PF=1.15 WR=38.5% H1=-0.81R H2=+1.86R (removed=12: 4 saved SL vs 8 clipped wins, Rejected Expectancy=+0.650R). Kept find_ict_2022_zones unchanged.
- Cấu hình chốt (effective_runtime): X10=`09484fad3298eb5b`

## 2026-12-27 01:31 UTC — [ab_test] Backtest-First Fix: find_liquidity_pools PWH/PWL prefer macro_frame over setup_frame (X6, B8, X5) — `ADOPTED`
- ID: `rj_20261227T013156Z_8dc0a6` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-10`
- Giả thuyết: Preferring macro_frame over 9min setup_frame for PWH/PWL eliminates partial-week Friday-tail extremes and Runtime-vs-Backtest window divergence.
- Tham số kiểm định: `htf_for_week = macro_frame if len>=30 else setup_frame`
- Tham số được chứng minh: `macro_frame preferred (60d X6+B8+X5: n=50, Net=+18.08R, PF=2.03, WR=66.0%, DD=5.23R, 0 regression)`
- Artifacts: `scratch/deep_research_all_flows/ab_pwh_pwl_audit.json`
- Kết luận: Applied PWH/PWL macro_frame preference in app/smc_strategy.py::find_liquidity_pools (shared 1:1 by Runtime and Backtest). Verified 0 regression on 60d True Live-Parity across X6, B8, X5 (n=50, Net=+18.08R, PF=2.03, H1=+8.88R, H2=+9.20R).
- Cấu hình chốt (effective_runtime): B8=`72b12d4500c86051`, X5=`e54febacedb16f31`, X6=`d23087addc300acd`

## 2026-12-27 03:21 UTC — [deep_audit] Boss AI 30d Calibration & Infrastructure Hardening (Package 2) (ALL) — `ADOPTED`
- ID: `rj_20261227T032146Z_bd6031` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-10`
- Giả thuyết: Kiem dinh nguyen nhan 0/90 ENTER_NOW, vong lap spam WATCH (41/42) va do phu du lieu cua Boss AI de hieu chuan min_score va va loi ha tang.
- Tham số kiểm định: `min_score in [55, 60, 62, 65, 68, 70] tren 15 lenh doi chung that; watch_remaining_wakeups<=3; min_wakeup_gap>=max(2m, LTF); pre_llm_core_gate; boss_ops 1m/1M isolation`
- Tham số được chứng minh: `keep min_score=65 (plateau [60..68], veto_net_saved_r=+7.82R); watch_remaining_wakeups<=3; min_wakeup_gap>=max(120s, LTF); pre_llm_core_gate; boss_ops 1min-only + step validation`
- Số liệu: `{"reviews_30d": 90, "payload_completeness_pct": 99.8, "veto_matched_n": 15, "thr_55_pass_sum_r": -4.26, "thr_65_pass_sum_r": 1.05, "thr_65_veto_net_saved_r": 7.82, "watch_spam_ratio": "41/42"}`
- Kết luận: Giu nguyen min_score=65 (tam vung phang [60..68], nhom 55-59 lo -5.31R). Da va 3 loi ky thuat: chan spam WATCH toi da 3 lan danh thuc + gian cach >= max(2m, LTF), chan dung do 1m/1M trong boss_ops.py, va chot chan pre-LLM khi thieu nen htf/mtf/ltf hoac bid/ask.
- Cấu hình chốt (effective_runtime): B1=`03ddb756c9b7da99`, B10=`239ff19bee06d8ac`, B11=`6ea02f34d5e6ffb8`, B12=`358546ccb0e4272a`, B2=`edbed23245783ecc`, B3=`aec2098dbc6b690c`, B4=`86b9360dc3aa90ad`, B5=`1ff3c55c4358fff4`, B6=`fbe95761cf4a804b`, B7=`fa16a5088048a5c1`, B8=`72b12d4500c86051`, B9=`0ce151d33372e6bb`, E1=`8c8ea89a8f71aed5`, E2=`4386aba2671444cc`, E3=`bc67d810be0d5de2`, G1=`9bac5cb2c7d47cd1`, G2=`618cdfe2e89fb95b`, G4=`4210c5bde43c61a8`, J1=`03f3d80569e89266`, O1=`157d9bfad445fbd9`, O2=`41c276ab052340c8`, O3=`51f127fe93b8f8da`, T1=`8b34c4b14b7285e2`, X1=`e2b2c7604937723b`, X10=`09484fad3298eb5b`, X11=`84fbd2b388d1f9de`, X2=`934e054b74a629f8`, X3=`b25f6d5b06981af4`, X4=`478372d3aafe895c`, X5=`e54febacedb16f31`, X6=`d23087addc300acd`, X7=`cf7a94710275e15e`, X8=`4ef9143551ffd04d`, X9=`aa22d20c42968c3e`

## 2026-12-27 10:58 UTC — [plateau] B11 ICT Unicorn Plateau Upgrade: displacement_mult 0.55 -> 0.79 (45d + 97d Full-Tick OOS) (B11) — `ADOPTED`
- ID: `rj_20261227T105842Z_42ea64` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-10`
- Giả thuyết: Nâng ngưỡng xung lực thân nến displacement_mult của B11 (BTC 3m/9m/1h Unicorn) lên vùng chuẩn biến động BTC [0.63..0.79] để loại bỏ FVG nhiễu nội phiên gây WRONG_BIAS_OR_CHASE và STOP_HUNT_INDUCEMENT, giữ nguyên max_chase_atr=2.5
- Tham số kiểm định: `Axis-A displacement_mult=[0.31,0.39,0.47,0.63,0.71,0.79]; Axis-B max_chase_atr=[1.3,1.7,2.1,2.9,3.3,3.7]`
- Tham số được chứng minh: `displacement_mult=0.79 (plateau [0.63, 0.71, 0.79]; max_chase_atr<=2.1 bác bỏ do âm trên 97d OOS)`
- Số liệu: `{"baseline_45d": {"n": 46, "net_r": -3.64, "pf": 0.87, "wr_pct": 39.1, "mdd_r": 10.26}, "proposed_45d": {"n": 33, "net_r": 2.54, "pf": 1.14, "wr_pct": 45.5, "mdd_r": 7.11, "delta_net_r": 6.18, "saved_sl": 10, "clipped_win": 5, "rej_exp_r": -0.233}, "baseline_97d": {"n": 97, "net_r": -6.75, "pf": 0.88, "wr_pct": 38.1, "mdd_r": 15.98}, "proposed_97d": {"n": 70, "net_r": 2.34, "pf": 1.06, "wr_pct": 42.9, "mdd_r": 12.13, "delta_net_r": 9.09, "saved_sl": 21, "clipped_win": 11, "rej_exp_r": -0.203}}`
- Artifacts: `scratch/tournaments/plateau_45d_all34/per_flow/axis_a/B11/referee_report.json`, `scratch/tournaments/plateau_97d_sub10/per_flow/axis_a/B11/referee_report.json`, `scratch/tournaments/b11_applied_verification.json`
- Kết luận: Bình nguyên [0.63, 0.71, 0.79] vượt 5/5 cổng Trọng tài trên cả 45d (+6.18R, DD -3.15R, H1/H2 đều dương) và 97d Full-Tick OOS (+9.09R, DD -3.85R, RejExp=-0.203R). Đã đồng bộ 3 tầng SSOT (SQLite + flows_seed.json + app/experimental_flows.py).
- Cấu hình chốt (effective_runtime): B11=`94d8a619df86eb82`
- Khóa thay đổi so với snapshot trước: B11: displacement_mult

## 2026-12-27 10:58 UTC — [plateau] Bác bỏ 4 giả thuyết thắng cục bộ 45d nhưng sụp đổ trên kiểm chứng chéo 97d Full-Tick OOS (B5, T1, J1, G4) — `REJECTED`
- ID: `rj_20261227T105848Z_56f9bf` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-10`
- Giả thuyết: Kiểm chứng chéo Out-of-Sample 97d (21/09-27/12, gồm 52d OOS chưa thấy) đối với các dải tham số đạt 5/5 cổng trên cửa sổ 45d của B5, T1, J1, G4
- Tham số kiểm định: `B5 counter_htf_min_macro_stretch_atr=[1.75,2.0,2.25]; T1 counter_htf_min_macro_stretch_atr=[0.75,1.0,1.25,1.5]; J1 max_macro_adx=[19,21,23,27,29,31]; G4 max_chase_atr=[2.05,2.3,2.55]`
- Số liệu: `{"B5_97d": {"base_net_r": 12.35, "cand_1.75_2.0_dnet_r": -1.18}, "T1_97d": {"base_net_r": 10.98, "cand_0.75_1.5_dnet_r": -2.75}, "J1_97d": {"base_net_r": 7.68, "cand_19_23_dnet_r": -5.69}, "G4_97d": {"base_net_r": 4.34, "cand_2.3_2.55_dnet_r": -0.46}}`
- Artifacts: `scratch/tournaments/plateau_45d_all34/master_plateau_summary.json`, `scratch/tournaments/plateau_97d_sub10/master_plateau_summary.json`
- Kết luận: Cả 4 giả thuyết dương trên 45d đều âm hoặc đảo chiều trên 97d OOS: B5 siết stretch cắt mất lệnh thắng OOS; T1 bật counter_stretch làm giảm -1.07R..-2.75R; J1 adx<25 lỗ -5.69R..-0.68R trên 97d (25.0 là điểm yên ngựa tối ưu); G4 nới chase làm tăng DD trên 97d. Giữ nguyên 100%.
- Cấu hình chốt (effective_runtime): B5=`1ff3c55c4358fff4`, G4=`4210c5bde43c61a8`, J1=`03f3d80569e89266`, T1=`8b34c4b14b7285e2`

## 2026-12-27 10:59 UTC — [plateau] Kiểm định sâu Vùng phẳng Tham số (Plateau Audit) toàn bộ 34 luồng (408 điểm 45d + 120 điểm 97d Full-Tick) (ALL) — `MONITOR`
- ID: `rj_20261227T105900Z_b1f25d` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-10`
- Giả thuyết: Khảo sát lưới 2 trục x 6 điểm bất đối xứng quanh Baseline cho 9 họ POI trên toàn bộ 34 luồng để xác nhận độ bền vùng phẳng và phát hiện rò rỉ vi cấu trúc
- Tham số kiểm định: `34 flows x 2 axes x 6 points = 408 runs (45d) + 10 flows x 2 axes x 6 points = 120 runs (97d Full-Tick OOS)`
- Số liệu: `{"portfolio_45d": {"baseline_net_r": 143.29, "post_b11_net_r": 149.47, "trades": 376, "tick_pct": 97.1}, "portfolio_97d": {"baseline_net_r": 269.32, "post_b11_net_r": 278.41, "trades": 806, "tick_pct": 98.6, "positive_flows_after": 33}}`
- Artifacts: `scratch/tournaments/plateau_45d_all34/master_plateau_summary.json`, `scratch/tournaments/plateau_97d_all34/baseline/run_20261227T085504Z_504335f4.json`, `scratch/tournaments/plateau_97d_sub10/master_plateau_summary.json`
- Kết luận: Đã vá lỗi ánh xạ 5 luồng core ủy quyền (B1,X1,X5,E1,G1) trong quant_tournament_harness.py. 11/11 luồng Vàng X1..X11 và đa số luồng BTC/FX/Oil/Index đã nằm ngay đỉnh bình nguyên; chỉ nâng cấp B11 displacement_mult 0.55->0.79 (+6.18R 45d / +9.09R 97d), giữ nguyên 33 luồng còn lại (B1/E3/G1 chỉ lệch 1 lệnh RejExp=0; B4 theo dõi WF; G2 theo dõi ở PAPER).
- Cấu hình chốt (effective_runtime): B1=`03ddb756c9b7da99`, B10=`239ff19bee06d8ac`, B11=`94d8a619df86eb82`, B12=`358546ccb0e4272a`, B2=`edbed23245783ecc`, B3=`aec2098dbc6b690c`, B4=`86b9360dc3aa90ad`, B5=`1ff3c55c4358fff4`, B6=`fbe95761cf4a804b`, B7=`fa16a5088048a5c1`, B8=`72b12d4500c86051`, B9=`0ce151d33372e6bb`, E1=`8c8ea89a8f71aed5`, E2=`4386aba2671444cc`, E3=`bc67d810be0d5de2`, G1=`9bac5cb2c7d47cd1`, G2=`618cdfe2e89fb95b`, G4=`4210c5bde43c61a8`, J1=`03f3d80569e89266`, O1=`157d9bfad445fbd9`, O2=`41c276ab052340c8`, O3=`51f127fe93b8f8da`, T1=`8b34c4b14b7285e2`, X1=`e2b2c7604937723b`, X10=`09484fad3298eb5b`, X11=`84fbd2b388d1f9de`, X2=`934e054b74a629f8`, X3=`b25f6d5b06981af4`, X4=`478372d3aafe895c`, X5=`e54febacedb16f31`, X6=`d23087addc300acd`, X7=`cf7a94710275e15e`, X8=`4ef9143551ffd04d`, X9=`aa22d20c42968c3e`

## 2026-12-28 01:01 UTC — [plateau] B7 Broken Liquidity S/R Flip ATR SL Upgrade (<30d): buffer_atr_mult 0.80 -> 0.50 (B7) — `ADOPTED`
- ID: `rj_20261228T010102Z_a80dc0` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-11`
- Giả thuyết: Giảm đệm buffer_atr_mult của B7 (5m/15m/1h liq_flip_retest) từ 0.80 về tâm bình nguyên 0.50 [0.35..0.65] (giữ nguyên sàn cứng sl_min_dist=380.0) để thu gọn khoảng 1R bị phình sau mặt phẳng S/R Flip mỏng, khắc phục rò rỉ Half-2 và nâng tỷ lệ đạt BE/TP
- Tham số kiểm định: `buffer_atr_mult=[0.35,0.50,0.65,0.95,1.10,1.25]; max_sl_atr=[2.4..4.8]; max_sl_chase_atr=[2.8..5.2]; primary_rr=[1.09..1.81]; Marginal Value SLxTP`
- Tham số được chứng minh: `buffer_atr_mult=0.50 (plateau [0.35, 0.50, 0.65]; primary_rr=1.69 và max_sl_chase_atr=3.20 có đóng góp biên âm nên giữ nguyên 1.45 và 4.00)`
- Số liệu: `{"recent_28d_base": {"n": 14, "net_r": 0.57, "pf": 1.07, "mdd_r": 2.03}, "recent_28d_prop": {"n": 15, "net_r": 5.69, "pf": 1.91, "mdd_r": 2.03, "delta_net_r": 5.12, "saved_sl": 1, "clipped_win": 0, "rej_exp_r": -1.508}, "prior_28d_oos_base": {"n": 15, "net_r": 7.29, "pf": 2.79, "mdd_r": 1.04}, "prior_28d_oos_prop": {"n": 15, "net_r": 8.75, "pf": 3.16, "mdd_r": 1.04, "delta_net_r": 1.46}}`
- Artifacts: `scratch/tournaments/btc_sl_tp_28d/per_flow/sl_buf_atr/B7/referee_report.json`, `scratch/tournaments/btc_sl_tp_28d/marginal_and_oos28d/verification_report.json`, `scratch/tournaments/btc_sl_tp_28d/b7_applied_verification.json`
- Kết luận: B7 buffer_atr_mult=0.50 thắng tuyệt đối 5/5 cổng Trọng tài trên cả Recent 28d (+5.12R, PF 1.07->1.91, H1/H2=+3.31/+2.38R) lẫn Prior 28d OOS (+1.46R, PF 2.79->3.16, H1/H2=+5.07/+3.68R) và vượt kiểm định Marginal Value độc lập. Đã đồng bộ 3 tầng SSOT.
- Cấu hình chốt (effective_runtime): B7=`f42b5590c3374e88`
- Khóa thay đổi so với snapshot trước: B7: buffer_atr_mult

## 2026-12-28 01:01 UTC — [plateau] Bác bỏ 5 giả thuyết ATR SL/TP thắng cục bộ Recent 28d nhưng sụp đổ trên Prior 28d OOS (<30d) (B1, B2, B3, B4, B11) — `REJECTED`
- ID: `rj_20261228T010105Z_5ea2fb` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-11`
- Giả thuyết: Đối chứng chéo trên cửa sổ 28 ngày liền trước độc lập (02/11-29/11 OOS) đối với các tham số ATR SL/TP vượt cổng trên Recent 28d (30/11-28/12)
- Tham số kiểm định: `B1 max_sl_atr=5.0,max_sl_chase_atr=6.5; B2 max_sl_atr=2.1,buffer_atr_mult=0.46; B3 max_sl_atr=2.6,primary_rr=1.36; B4 buffer_atr_mult=0.51; B11 max_sl_atr=3.4`
- Số liệu: `{"B1_oos_dnet": -1.35, "B2_oos_dnet": -4.94, "B3_oos_dnet": -0.8, "B4_oos_dnet": -2.24, "B11_oos_dnet": -0.55}`
- Artifacts: `scratch/tournaments/btc_sl_tp_28d/master_btc_sl_tp_28d.json`, `scratch/tournaments/btc_sl_tp_28d/marginal_and_oos28d/verification_report.json`
- Kết luận: Cả 5 giả thuyết đều âm hoặc vi phạm cổng chống overfit trên Prior 28d OOS: B2 siết max_sl_atr=2.1 làm sụp -4.94R OOS; B1 nới SL làm giảm -1.35R..-2.35R OOS; B3 hạ primary_rr=1.36 làm âm -0.80R OOS; B4 buf=0.51 lỗ -2.24R OOS và vẫn PF<0.7 trên Recent 28d; B11 mở max_sl_atr=3.4 lỗ -0.55R OOS. Giữ nguyên 100%.
- Cấu hình chốt (effective_runtime): B1=`03ddb756c9b7da99`, B11=`94d8a619df86eb82`, B2=`edbed23245783ecc`, B3=`aec2098dbc6b690c`, B4=`86b9360dc3aa90ad`

## 2026-12-28 01:01 UTC — [plateau] Kiểm định sâu Hệ số ATR SL & TP (<30 ngày: 28d Recent + 28d Prior OOS) toàn bộ 12 luồng BTCUSDc (B1, B2, B3, B4, B5, B6, B7, B8, B9, B10, B11, B12) — `MONITOR`
- ID: `rj_20261228T010109Z_8ef8f6` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-11`
- Giả thuyết: Khảo sát lưới Plateau 4 trục hệ số ATR SL/TP (buffer_atr_mult, max_sl_atr, max_sl_chase_atr, primary_rr) x 6 điểm (288 đánh giá) kèm giải phẫu chạm biên và Marginal Value SLxTP cho B1..B12
- Tham số kiểm định: `12 BTC flows x 4 axes x 6 points = 288 runs (Recent 28d) + 60 Marginal Value & Prior 28d OOS runs`
- Số liệu: `{"btc_recent_28d": {"baseline_net_r": 18.91, "post_b7_net_r": 24.03, "trades": 102, "pf_before": 1.38}}`
- Artifacts: `scratch/tournaments/btc_sl_tp_28d/master_btc_sl_tp_28d.json`, `scratch/tournaments/btc_sl_tp_28d/autopsy_28d.json`, `scratch/tournaments/btc_sl_tp_28d/marginal_and_oos28d/verification_report.json`
- Kết luận: B5, B8, B9 nằm ngay đỉnh bình nguyên trên cả 4 trục ATR SL/TP; B6, B10, B12 cỡ mẫu nhỏ (2-3 lệnh) giữ ở PAPER; B1, B2, B3, B4, B11 giữ nguyên nhờ chặn overfit qua Prior 28d OOS; duy nhất B7 nâng cấp buffer_atr_mult 0.80->0.50 (+5.12R Recent 28d, +1.46R Prior 28d OOS).
- Cấu hình chốt (effective_runtime): B1=`03ddb756c9b7da99`, B10=`239ff19bee06d8ac`, B11=`94d8a619df86eb82`, B12=`358546ccb0e4272a`, B2=`edbed23245783ecc`, B3=`aec2098dbc6b690c`, B4=`86b9360dc3aa90ad`, B5=`1ff3c55c4358fff4`, B6=`fbe95761cf4a804b`, B7=`f42b5590c3374e88`, B8=`72b12d4500c86051`, B9=`0ce151d33372e6bb`

## 2026-12-28 08:18 UTC — [rnd] Marginal Value Ablation SL Modifications & Non-Plateau DOL Flows (XAU+BTC 45d/90d) (X1, X3, X4, X5, X6, X8, X9, B1, B3, B5, B7, B8, B9, B10, B11, B12) — `REJECTED`
- ID: `rj_20261228T081844Z_6f2422` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-11`
- Giả thuyết: Kiem dinh tach biet dong gop bien (Marginal Value) giua sua SL (V1 non-clamp reject, V1b tight de-inflate, V4_SL liquidity-shielded widening) va Tiered Clear-Path DOL TP tren 23 luong XAU+BTC (45d & 90d)
- Tham số kiểm định: `V1:sl_strict_nonclamp; V1b:sl_geom_deinflate; V4_SL:sl_pool_shield_reach_atr=0.35,pad=0.08,max_grace=1.18; V4_TP_grid:pt1..pt5`
- Số liệu: `{"base_45d_net_r": 129.28, "v1_sl_dnet_r": -51.74, "v1b_sl_dnet_r": -14.04, "v4_sl_dnet_r": -10.58, "v4_sl_rej_exp_r": 1.364, "x3_consec": 1, "x5_consec": 1, "b5_consec": 2}`
- Artifacts: `scratch/sl_tp_structure_rnd/geometry_autopsy_90d.json`, `scratch/sl_tp_structure_rnd/final_plateau_90d_45d_verdict.json`
- Kết luận: Moi bien the sua SL deu co Marginal Value am (V1 -51.74R, V1b -14.04R, V4_SL -10.58R do pha loang 1R lam tre BE 1.2R). X3 (1/5), X5 (1/5), B5 (2/5) bi loai boi cong Plateau 5 diem 45d+90d; giu nguyen legacy_clamped SL va tp_mode=legacy_rr tren 16 luong nay.
- Cấu hình chốt (effective_runtime): B1=`b762ddc1d2af7e82`, B10=`d0ff8bc6982150a5`, B11=`75d13e3437d5fb15`, B12=`31125317a84a9891`, B3=`62d1f48c631e3255`, B5=`57533fcf129922fa`, B7=`8794376d59d39ad0`, B8=`f5b67ab0ff6eb930`, B9=`ba77160622450f1d`, X1=`0aca181feac3ba76`, X3=`c35f8d3806e2285f`, X4=`848e350bf73ef615`, X5=`1f4c94898a074c89`, X6=`5dda0028a167d205`, X8=`87383e1ed36b8e32`, X9=`97f4a22aeed0d951`
- Khóa thay đổi so với snapshot trước: B1: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; B10: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; B11: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; B12: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; B3: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; B5: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; B7: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; B8: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; B9: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; X1: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; X3: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; X4: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; X5: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; X6: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; X8: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; X9: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr

## 2026-12-28 08:18 UTC — [plateau] Adopt Tiered Clear-Path DOL TP + Independent R:R Gate on 7 Dual-Window Plateau Winners (45d & 90d) (X2, X7, X10, X11, B2, B4, B6) — `ADOPTED`
- ID: `rj_20261228T081847Z_2c0210` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-11`
- Giả thuyết: Xac dinh SL doc lap truoc (legacy_clamped), sau do dinh gia TP theo ban do thanh khoan phan tang da khung (1H/4H Unbroken OB, Setup FVG CE, Major Pools) kem chan fail-closed tuong PMH/PML & 4H OB (<0.85R) va cong doc lap R:R >= 1.22R
- Tham số kiểm định: `5-point grid pt_1(1.15,1.75,0.20,0.08)..pt_5(1.25,1.95,0.30,0.12) tren ca 45d va 90d`
- Tham số được chứng minh: `tp_mode=tiered_clear_path_dol,min_effective_rr=1.22,max_dol_rr_cap=1.90,outward_extra_rr=0.28,dol_front_run_atr=0.11,wall_front_pad_atr=0.15,inward_min_score=2.50,outward_min_score=2.00,hard_wall_min_rr=0.85,block_on_4h_ob_wall=True`
- Số liệu: `{"w7_45d_base_r": 38.05, "w7_45d_cand_r": 44.24, "w7_45d_dnet_r": 6.19, "w7_45d_pf_before": 1.88, "w7_45d_pf_after": 2.19, "w7_45d_dmdd_r": -2.17, "w7_45d_rej_exp_r": -0.712, "w7_90d_base_r": 69.48, "w7_90d_cand_r": 79.25, "w7_90d_dnet_r": 9.77, "w7_90d_pf_before": 1.86, "w7_90d_pf_after": 2.1, "w7_90d_dmdd_r": -2.17, "w7_90d_rej_exp_r": -0.418}`
- Artifacts: `scratch/sl_tp_structure_rnd/prod_apply_and_1to1_parity_report.json`, `scratch/sl_tp_structure_rnd/final_plateau_90d_45d_verdict.json`
- Kết luận: 7 luong X2(5/5), X7(3/5), X10(5/5), X11(5/5), B2(4/5), B4(5/5, xoa CREEPING_SL, dMDD -1.09R), B6(4/5) vuot du 5 cong chong overfit + Plateau >=3/5 diem tren ca 45d (+6.19R, PF 1.88->2.19) va 90d (+9.77R, PF 1.86->2.10). Da dong bo 1:1 app/, backtest_live_parity.py, tuning_build_dataset.py (BUILDER_VERSION=32), flows_seed.json va SQLite.
- Cấu hình chốt (effective_runtime): B2=`80bc2c1df15f41c1`, B4=`cba0b49848f05527`, B6=`c5d3a7284979f178`, X10=`7202a0ea2d8c8ce2`, X11=`4cc9a6ae83962297`, X2=`35212c5c0e315a67`, X7=`88fa8eb0ed9080a4`
- Khóa thay đổi so với snapshot trước: B2: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; B4: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; B6: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; X10: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; X11: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; X2: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; X7: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr

## 2026-12-28 08:18 UTC — [config_change] Sync ExperimentalFlowConfig DOL TP Schema Defaults (tp_mode=legacy_rr, BUILDER_VERSION=32) (X1, X3, X4, X5, X6, X8, X9, B1, B3, B5, B7, B8, B9, B10, B11, B12, G1, G2, G4, E1, E2, E3, J1, T1, O1, O2, O3) — `ADOPTED`
- ID: `rj_20261228T081849Z_cdd2ec` | Applied: `True` | Commit: `5019dd5` | Review sau: `2027-01-11`
- Giả thuyết: Dong bo schema 10 truong cau hinh Tiered DOL TP voi mac dinh tp_mode=legacy_rr (0 thay doi hanh vi) cho 27 luong khong nang cap de neo config_snapshot SSOT
- Tham số kiểm định: `tp_mode=legacy_rr`
- Tham số được chứng minh: `tp_mode=legacy_rr,min_effective_rr=1.22,max_dol_rr_cap=1.90,outward_extra_rr=0.28,dol_front_run_atr=0.11,wall_front_pad_atr=0.15,inward_min_score=2.50,outward_min_score=2.00,hard_wall_min_rr=0.85,block_on_4h_ob_wall=True`
- Artifacts: `scratch/sl_tp_structure_rnd/prod_apply_and_1to1_parity_report.json`
- Kết luận: Neo snapshot schema BUILDER_VERSION=32 (tp_mode=legacy_rr, giu nguyen 100% logic cu) cho 27 luong con lai.
- Cấu hình chốt (effective_runtime): B1=`b762ddc1d2af7e82`, B10=`d0ff8bc6982150a5`, B11=`75d13e3437d5fb15`, B12=`31125317a84a9891`, B3=`62d1f48c631e3255`, B5=`57533fcf129922fa`, B7=`8794376d59d39ad0`, B8=`f5b67ab0ff6eb930`, B9=`ba77160622450f1d`, E1=`10fe4fbc3c41f1b2`, E2=`87a63c0440bccd66`, E3=`8f2cbac964d0189c`, G1=`577d34bd4088ff9e`, G2=`bfced1a3f653d493`, G4=`a0b0f04df4d7e068`, J1=`4cd4a761a63364ea`, O1=`e1ce2d01594e0c7e`, O2=`7078eb29971c6647`, O3=`e08a3d99cc057d75`, T1=`7e690010b265c09c`, X1=`0aca181feac3ba76`, X3=`c35f8d3806e2285f`, X4=`848e350bf73ef615`, X5=`1f4c94898a074c89`, X6=`5dda0028a167d205`, X8=`87383e1ed36b8e32`, X9=`97f4a22aeed0d951`
- Khóa thay đổi so với snapshot trước: E1: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; E2: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; E3: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; G1: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; G2: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; G4: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; J1: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; O1: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; O2: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; O3: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr; T1: block_on_4h_ob_wall, dol_front_run_atr, hard_wall_min_rr, inward_min_score, max_dol_rr_cap, min_effective_rr, outward_extra_rr, outward_min_score, tp_mode, wall_front_pad_atr

## 2026-12-28 10:25 UTC — [ab_test] Group 1 Static Entry-Time SL Geometry R&D: True MSS Protected Swing (G1A) & Decoupled Liquidity-Pool Shield SL (G1B/G1D) (X1, X2, X3, X4, X5, X6, X7, X8, X9, X10, X11, B1, B2, B3, B4, B5, B6, B7, B8, B9, B10, B11, B12) — `REJECTED`
- ID: `rj_20261228T102510Z_b9ed8e` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-11`
- Giả thuyết: Kiem dinh Nhom 1 cai tien SL tai thoi diem Entry tren 23 luong XAU+BTC (45d & 90d): (1) G1A1/G1A2 mo rong cua so neo SL theo True MSS Protected Swing + retest_window_bars (toi da 24 nen) va neo OTE 62% cho vung day; (2) G1B1/G1B2 boc SL qua resting liquidity pool chua quet (score>=2.50, reach<=0.32 ATR, pad=0.08 ATR, max_risk_mult<=1.22) nhung giu nguyen TP theo base_risk (va thu tach BE theo base_risk); (3) G1D chan lenh khi co inducement pool chua quet ngay duoi SL.
- Tham số kiểm định: `g1a1(mss_lookback=24,thick_depth=0.50), g1a2(thick_depth=0.62), g1b1(pool_shield_score=2.50,reach=0.32ATR,pad=0.08ATR,max_mult=1.22,std_be), g1b2(decoupled_base_r_be=true), g1c(g1a1+g1b2), g1d(block_unswept_inducement_score>=2.90,reach<=0.28ATR)`
- Số liệu: `{"45d_base_net_r": 136.47, "45d_g1a1_dnet_r": -8.03, "45d_g1a2_dnet_r": -14.73, "45d_g1b1_dnet_r": 1.27, "45d_g1b2_dnet_r": 1.27, "45d_g1c_dnet_r": -5.71, "45d_g1d_dnet_r": -4.95, "90d_base_net_r": 221.84, "90d_g1a1_dnet_r": -6.06, "90d_g1a2_dnet_r": -12.76, "90d_g1b1_dnet_r": 3.33, "90d_g1b2_dnet_r": 1.37, "90d_g1c_dnet_r": -3.46, "90d_g1d_dnet_r": -30.8, "90d_g1b1_true_sl_to_win_conversions": 2}`
- Artifacts: `scratch/group1_sl_rnd/group1_ablation_45d_90d_report.json`
- Kết luận: REJECTED toan bo Nhom 1 (giu nguyen 100% code production va SQLite SSOT): (1) G1A1 (-8.03R 45d / -6.06R 90d, 0 flow Dual-Pass) va G1A2 OTE-62% (-14.73R 45d / -12.76R 90d) lam phinh base_risk, day xa TP va pha loang R tren 34-54 lenh; (2) G1D chan inducement pool duoi SL cat nham 45 lenh thang vs 30 SL (-30.80R 90d, RejExp=+0.432R); (3) G1B2 tach BE theo base_risk kem hon G1B1 -1.96R tren 90d do keo BE som bi quet hoa von; (4) G1B1 tuy duong nhe tren tong 23 luong (+1.27R 45d / +3.33R 90d) nhung X-Ray 44 lenh sua tren 90d cho thay chi cuu duoc dung 2/209 lenh SL->TP (0.95%, tren X5 va B7 nhung lai bo lo 2 lenh TP ke tiep +1.60R/+1.86R do dang ban vi the), trong khi 2 luong Dual-Pass B5 va B11 cuu 0/6 lenh SL (loi nhuan B11 +1.15R den tu 1 lenh thang tre Trail ngau nhien, B5 +0.32R chi do giam ty le gap-slippage/R khi van can SL), va lam pha loang R tren 23 lenh thang khac.
- Cấu hình chốt (effective_runtime): B1=`b762ddc1d2af7e82`, B10=`d0ff8bc6982150a5`, B11=`75d13e3437d5fb15`, B12=`31125317a84a9891`, B2=`80bc2c1df15f41c1`, B3=`62d1f48c631e3255`, B4=`cba0b49848f05527`, B5=`57533fcf129922fa`, B6=`c5d3a7284979f178`, B7=`8794376d59d39ad0`, B8=`f5b67ab0ff6eb930`, B9=`ba77160622450f1d`, X1=`0aca181feac3ba76`, X10=`7202a0ea2d8c8ce2`, X11=`4cc9a6ae83962297`, X2=`35212c5c0e315a67`, X3=`c35f8d3806e2285f`, X4=`848e350bf73ef615`, X5=`1f4c94898a074c89`, X6=`5dda0028a167d205`, X7=`88fa8eb0ed9080a4`, X8=`87383e1ed36b8e32`, X9=`97f4a22aeed0d951`

## 2026-12-28 19:41 UTC — [deep_audit] Wave 1 Read-Only Quantitative Baseline Audit & Deep Research Plan (34 Flows + BOSS) (ALL) — `MONITOR`
- ID: `rj_20261228T194135Z_2fb438` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-11`
- Giả thuyết: Khao sat do phu Tick/OHLCV 7 ma, suc khoe 34 luong SSOT, giai phau 29 ca doi chung Boss AI (+12.8R veto / -3.57R ENTER_NOW), phat hien rac TRAP_TEST (71/78) tren XAU shield va khoa danh muc 9 nhom REJECTED truoc Pha 2 Deep Research.
- Tham số kiểm định: `Read-only baseline inventory across 45d, 90d, 97d Full-Tick & 30d Live/Paper/Boss`
- Artifacts: `scratch/wave1_audit/quant_baseline_plan.md`, `scratch/wave1_audit/final_tables.json`
- Kết luận: Tick tuoi den 28/12 19:29Z (Tier-1 1Y cho XAU/BTC/GBP/EUR/JPY; Tier-2 99d tu 20/09 cho USTEC/USOIL; canh bao khung OHLCV phu khong active dung o 18-25/12). 14 LIVE (0 OPEN) + 20 PAPER (1 OPEN tren B2). Uu tien Pha 2: G2 (-2.13R 97d), T1/B4/X1/G1/J1 (CREEPING_SL), mo rong Tiered DOL TP sang 11 luong FX/Oil/Index, B1 antitrap (-20.09R vs XAU 71/78 TRAP_TEST rac), va Boss Discount-Short cap.
- Cấu hình chốt (effective_runtime): B1=`b762ddc1d2af7e82`, B10=`d0ff8bc6982150a5`, B11=`75d13e3437d5fb15`, B12=`31125317a84a9891`, B2=`80bc2c1df15f41c1`, B3=`62d1f48c631e3255`, B4=`cba0b49848f05527`, B5=`57533fcf129922fa`, B6=`c5d3a7284979f178`, B7=`8794376d59d39ad0`, B8=`f5b67ab0ff6eb930`, B9=`ba77160622450f1d`, E1=`10fe4fbc3c41f1b2`, E2=`87a63c0440bccd66`, E3=`8f2cbac964d0189c`, G1=`577d34bd4088ff9e`, G2=`bfced1a3f653d493`, G4=`a0b0f04df4d7e068`, J1=`4cd4a761a63364ea`, O1=`e1ce2d01594e0c7e`, O2=`7078eb29971c6647`, O3=`e08a3d99cc057d75`, T1=`7e690010b265c09c`, X1=`0aca181feac3ba76`, X10=`7202a0ea2d8c8ce2`, X11=`4cc9a6ae83962297`, X2=`35212c5c0e315a67`, X3=`c35f8d3806e2285f`, X4=`848e350bf73ef615`, X5=`1f4c94898a074c89`, X6=`5dda0028a167d205`, X7=`88fa8eb0ed9080a4`, X8=`87383e1ed36b8e32`, X9=`97f4a22aeed0d951`

## 2026-12-30 15:43 UTC — [deep_audit] Wave 3 Multi-Subagent Deep Audit, Cross-QA & 60d All-34-Flows Live-Parity Backtest (ALL) — `MONITOR`
- ID: `rj_20261230T154308Z_218577` | Applied: `False` | Commit: `5019dd5` | Review sau: `2027-01-13`
- Giả thuyết: Auditing Core Strategy/Parity, Execution/Infra, Ops/Tools, and Docs with 4 read-only auditors + 3 parallel fixers + Cross-QA eliminates 28 hidden/edge-case bugs and establishes an updated 60d True Live-Parity baseline across all 34 flows.
- Tham số kiểm định: `Zero strategy/filter parameter changes; 28 code/parity/infra/ops bug fixes + 60d 34-flow True Live-Parity backtest & Tournament Scout`
- Số liệu: `{"window_days": 60, "flows": 34, "total_trades": 476, "net_r": 197.45, "portfolio_net_r": 197.77, "portfolio_max_dd_pct": 32.96, "tick_exact_n": 34, "tick_exact_pf": 1.54, "tick_exact_net_r": 6.95, "ohlc_n": 442, "ohlc_pf": 2.15, "ohlc_net_r": 190.5, "positive_flows": 32, "zero_trade_flows": ["E1"], "negative_flows": ["G1"], "top_scout_targets": ["B11", "G1", "X1", "X6", "J1", "B2", "G2", "O3"], "tests_passed": 1067, "test_files": 68}`
- Artifacts: `scratch/deep_research_wave3/run_20261230T154110Z_caa794db.json`, `scratch/tournaments/wave3_deep_research_60d/scout_briefs.json`
- Kết luận: Fixed 28 verified code/parity/infra/ops bugs with Cross-QA verification (1,067/1,067 unit tests PASS across 68 files, 0 comments, ruff clean). 60d Live-Parity backtest across all 34 flows achieved Net +197.45R (n=476, 32/34 positive, Tick-Exact PF=1.54 +6.95R). Top next Backtest-First R&D targets: B11 (n=47, Net=+0.01R, DD=9.85R, 42.3% WRONG_BIAS_OR_CHASE), G1 (-0.10R), E1 (n=0 starved), and tail SL drift on X1/X6/B2.
- Cấu hình chốt (effective_runtime): B1=`b762ddc1d2af7e82`, B10=`d0ff8bc6982150a5`, B11=`75d13e3437d5fb15`, B12=`31125317a84a9891`, B2=`80bc2c1df15f41c1`, B3=`62d1f48c631e3255`, B4=`cba0b49848f05527`, B5=`57533fcf129922fa`, B6=`c5d3a7284979f178`, B7=`8794376d59d39ad0`, B8=`f5b67ab0ff6eb930`, B9=`ba77160622450f1d`, E1=`10fe4fbc3c41f1b2`, E2=`87a63c0440bccd66`, E3=`8f2cbac964d0189c`, G1=`577d34bd4088ff9e`, G2=`bfced1a3f653d493`, G4=`a0b0f04df4d7e068`, J1=`4cd4a761a63364ea`, O1=`e1ce2d01594e0c7e`, O2=`7078eb29971c6647`, O3=`e08a3d99cc057d75`, T1=`7e690010b265c09c`, X1=`0aca181feac3ba76`, X10=`7202a0ea2d8c8ce2`, X11=`4cc9a6ae83962297`, X2=`35212c5c0e315a67`, X3=`c35f8d3806e2285f`, X4=`848e350bf73ef615`, X5=`1f4c94898a074c89`, X6=`5dda0028a167d205`, X7=`88fa8eb0ed9080a4`, X8=`87383e1ed36b8e32`, X9=`97f4a22aeed0d951`

## 2026-12-30 22:52 UTC — [parity_investigation] Fix G2 order_rejected float-artifact quote snapping and per-trade tick_exact mask (G2) — `ADOPTED`
- ID: `rj_20261230T225233Z_8f6eaa` | Applied: `True` | Commit: `c0c4849` | Review sau: `2027-01-13`
- Giả thuyết: G2 missed TP +1.40R at 2026-12-30T07:15Z due to unsnapped float quote 1.2720500000000001 failing _validate_price; 50/55 BT trades falsely marked tick_exact=False due to future 7d OHLC splice
- Tham số kiểm định: `PaperTradingService._normalize_quote_for_spec + slice_price_stream_after_with_mask`
- Tham số được chứng minh: `PaperTradingService._normalize_quote_for_spec in _fresh_quote, entry snap in ExperimentalFlowManager._execute_entry, per-point tick_mask in _sim_forward_live_parity`
- Artifacts: `scratch/parity_audits/latest_drift.json`
- Kết luận: Fixed G2 Paper order_rejected (Decimal float artifact 1.2720500000000001 -> 1.27205) and fixed tick_exact classification & tick SL fill slippage in backtest_live_parity (tick_exact rose from 6/56 [10.7%] to 51/60 [85.0%], 7d BT Net -13.42R -> -19.15R matching real tick slippage).
- Cấu hình chốt (effective_runtime): G2=`bfced1a3f653d493`

## 2026-12-30 22:52 UTC — [parity_investigation] Root-cause B3 2026-12-30T14:55Z LOGIC_PARITY_ALERT as WebApp downtime (B3) — `MONITOR`
- ID: `rj_20261230T225241Z_7c31b9` | Applied: `False` | Commit: `c0c4849` | Review sau: `2027-01-13`
- Giả thuyết: B3 missed BUY signal at 2026-12-30T14:55Z because WebApp was offline rather than strategy logic drift
- Tham số kiểm định: `logs/app.log + live_journal.jsonl + parquet_ticks inspection`
- Artifacts: `scratch/parity_audits/latest_drift.json`
- Kết luận: Confirmed from logs/app.log that WebApp was offline from 21:22:12 VN (14:22Z) until restart at 22:09:53 VN (15:09Z), missing the 15:00Z heartbeat and B3 14:55Z signal; GAP-HEAL backfilled ticks on restart so parity_drift_audit saw no tick_gap > 120s. No strategy code drift.
- Cấu hình chốt (effective_runtime): B3=`62d1f48c631e3255`

## 2026-12-30 22:53 UTC — [rollback_test] Backtest-first 60d rollback test B2 trigger_tf 15min vs 30min vs 45min (B2) — `REJECTED`
- ID: `rj_20261230T225301Z_da8685` | Applied: `False` | Commit: `c0c4849` | Review sau: `2027-01-13`
- Giả thuyết: Rolling back B2 from 15min to legacy 45min could mitigate recent CREEPING_SL_ALERT
- Tham số kiểm định: `B2 trigger_tf in {15min, 30min, 45min} on 60d BTCUSDc (Half-1, Half-2, Last 7d)`
- Số liệu: `{"baseline_15m_60d": {"n": 41, "wr_pct": 58.5, "pf": 1.83, "net_r": 14.3, "h1_r": 12.65, "h2_r": 1.65, "w7_r": -4.17}, "candidate_30m_60d": {"n": 28, "wr_pct": 50.0, "pf": 1.55, "net_r": 7.73, "h1_r": 7.34, "h2_r": 0.39, "w7_r": -4.03}, "candidate_45m_60d": {"n": 20, "wr_pct": 45.0, "pf": 1.13, "net_r": 1.44, "h1_r": 3.13, "h2_r": -1.69, "w7_r": -3.04}}`
- Kết luận: Rejected rollback to 45min: current 15min outperforms both 30min and 45min across 60d (+14.30R vs +7.73R vs +1.44R), Half-1, and Half-2 (+1.65R vs +0.39R vs -1.69R). All three TFs hit 75-100% SL in the thin Christmas week; keep B2 at 15min on PAPER.
- Cấu hình chốt (effective_runtime): B2=`80bc2c1df15f41c1`

## 2026-12-31 11:25 UTC — [autopsy] XAUUSDc 14d-21d Price Action, Weak Entry Autopsy & SL=20 Counterfactual (X1, X2, X3, X4, X5, X6, X7, X8, X9, X10, X11) — `MONITOR`
- ID: `rj_20261231T112553Z_2cee69` | Applied: `False` | Commit: `c0c4849` | Review sau: `2027-01-14`
- Giả thuyết: Danh gia dien bien gia XAUUSDc 2 tuan cuoi 12/2026, chan doan nguyen nhan entry yeu va kiem chung gia thuyet noi SL len ~20 gia
- Tham số kiểm định: `baseline_live_parity vs counterfactual_fixed_sl_20usd (RR=1.6, BE=1.2R)`
- Số liệu: `{"14d_n": 34, "14d_net_r": 9.36, "14d_pf": 1.61, "w1_net_r": 15.55, "w2_net_r": -6.19, "w2_wr_pct": 20.0, "sl20_14d_net_r": 8.16, "sl20_delta_r": -1.2, "sl20_saved_sl": 1, "sl20_still_sl": 9, "sl20_degraded_wins": 6, "pathology_giveback": 8, "pathology_wrong_bias": 7, "pathology_stop_hunt": 3, "pathology_deep_early": 1}`
- Artifacts: `scratch/xau_2w_autopsy.json`, `scratch/xau_2w_sl20_sim.py`, `scratch/xau_2w_analysis.py`
- Kết luận: XAUUSDc 2 tuan (17-31/12) giam -106.70 gia voi ATR co hep manh (ATR14 1D 101->77.7, 1H 18.6->13.6) nhung ty le rau nen tang cao (Wick/Range 58%, rieng 22-30/12 65-82%). Tuan 1 (17-23/12) +15.55R (PF 3.19) nhung Tuan 2 thanh khoan mong Noel-Cuoi nam tut -6.19R (WR 20%, tail 4d SL% 80%). 78.9% lenh SL do Giveback (42.1%) + Wrong Bias/Chase (36.8%), chi 15.8% do Stop Hunt. Ep SL=20 gia giam Net R 14d tu +9.36R xuong +8.16R (-1.20R): chi cuu 1/15 SL trong khi pha hong 6/19 lenh thang do day BE len +24 gia va TP len +32 gia; dong nhat ket qua REJECTED 45d/90d (rj_20261228T081844Z_6f2422, rj_20261228T102510Z_b9ed8e).
- Cấu hình chốt (effective_runtime): X1=`0aca181feac3ba76`, X10=`7202a0ea2d8c8ce2`, X11=`4cc9a6ae83962297`, X2=`35212c5c0e315a67`, X3=`c35f8d3806e2285f`, X4=`848e350bf73ef615`, X5=`1f4c94898a074c89`, X6=`5dda0028a167d205`, X7=`88fa8eb0ed9080a4`, X8=`87383e1ed36b8e32`, X9=`97f4a22aeed0d951`

## 2026-12-31 12:55 UTC — [rnd] Thin-Liquidity and Holiday 3-Tier Shield (ALL) — `ADOPTED`
- ID: `rj_20261231T125541Z_9d4e5f` | Applied: `True` | Commit: `c0c4849` | Review sau: `2027-01-30`
- Giả thuyết: Multi-bank holiday (>=2 major central banks) breaks interbank liquidity; 0.5x risk on single-bank thin-liquidity days and Max Spread Gate (>3.5x baseline or >15% SL) protect tail risk without clipping normal-hour winners.
- Tham số kiểm định: `T1: USD-or-2banks vs >=2banks-only vs MajorFreeze; T2: spread/SL [0.06..0.30] x spread/p50 [2.0x..6.0x]; T3: Yellow block-breakout vs 0.5x-risk vs block-all`
- Tham số được chứng minh: `T1: MULTI_BANK_HOLIDAY_MIN_CURRENCIES=2 (exclude BTC/ETH); T2: MAX_SPREAD_TO_SL_RATIO=0.15, MAX_SPREAD_BASELINE_MULT=3.5; T3: THIN_LIQUIDITY_RISK_MULT=0.5`
- Số liệu: `{"baseline": {"n": 1102, "net_r": 291.26, "pf": 1.603, "wr_pct": 53.1, "max_dd_r": 24.14}, "tier1_multi_bank": {"n": 1092, "net_r": 292.77, "pf": 1.614, "wr_pct": 53.2, "saved_sl": 6, "clipped_win": 4, "rej_exp": -0.151}, "tier2_spread_gate": {"n": 1102, "net_r": 291.26, "pf": 1.603, "clipped_win": 0}, "tier3_yellow_half_risk": {"n": 1102, "net_r": 291.8, "pf": 1.605, "max_dd_r": 23.64}, "xmas_week_24_31_dec": {"n": 61, "net_r": -20.28, "wr_pct": 32.8, "pf": 0.54}}`
- Artifacts: `scratch/audit_spread_distribution.py`, `scratch/analyze_thin_liq_3tiers.py`
- Kết luận: Backtest True Live-Parity 15/08-31/12/2026 (n=1102): chan moi le USD hang 2 lam mat -14.37R (RejExp=+0.553R) nen REJECTED; chi nang cap Red Blackout khi >=2 NHTW lon cung nghi (tru BTC/ETH) dat +1.51R, PF 1.603->1.614, RejExp=-0.151R. Max Spread Gate (15% SL / 3.5x typical_spread) dat Clipped Win=0 gio thuong va chan spread 10x-14x ngay le. Thin-liquidity 0.5x risk giam MaxDD -0.50R, tang +0.54R. Da dong bo 1:1 Live/Paper/Backtest.
- Cấu hình chốt (effective_runtime): B1=`b762ddc1d2af7e82`, B10=`d0ff8bc6982150a5`, B11=`75d13e3437d5fb15`, B12=`31125317a84a9891`, B2=`80bc2c1df15f41c1`, B3=`62d1f48c631e3255`, B4=`cba0b49848f05527`, B5=`57533fcf129922fa`, B6=`c5d3a7284979f178`, B7=`8794376d59d39ad0`, B8=`f5b67ab0ff6eb930`, B9=`ba77160622450f1d`, E1=`10fe4fbc3c41f1b2`, E2=`87a63c0440bccd66`, E3=`8f2cbac964d0189c`, G1=`577d34bd4088ff9e`, G2=`bfced1a3f653d493`, G4=`a0b0f04df4d7e068`, J1=`4cd4a761a63364ea`, O1=`e1ce2d01594e0c7e`, O2=`7078eb29971c6647`, O3=`e08a3d99cc057d75`, T1=`7e690010b265c09c`, X1=`0aca181feac3ba76`, X10=`7202a0ea2d8c8ce2`, X11=`4cc9a6ae83962297`, X2=`35212c5c0e315a67`, X3=`c35f8d3806e2285f`, X4=`848e350bf73ef615`, X5=`1f4c94898a074c89`, X6=`5dda0028a167d205`, X7=`88fa8eb0ed9080a4`, X8=`87383e1ed36b8e32`, X9=`97f4a22aeed0d951`

## 2026-12-31 19:11 UTC — [autopsy] Forensic Autopsy X11 2026-12-31 23:00 VN Bottom-Short & Entry Filter Screening (1Y) (X11) — `MONITOR`
- ID: `rj_20261231T191118Z_225c0b` | Applied: `False` | Commit: `c0c4849` | Review sau: `2027-01-14`
- Giả thuyết: Kiem tra nguyen nhan lenh SELL X11 tai day 3570.82 luc 16:00 UTC 31/12/2026 va sang loc cac dac trung vi cau truc (align_1h, max_chase, fvg_age, rsi5, dealing_range, opposing_1h_ob_room) tren 1 nam 2026 (n=49).
- Tham số kiểm định: `align_1h, chase[0.5..1.85], fvg_age[1..7], raid_dist[1.5..3.0], e21_5m[0.5..1.25], fav_rsi5[25..40], fav_dr1h/4h, ob1h_room[0.40..1.00]`
- Số liệu: `{"baseline_1y": {"n": 49, "net_r": 15.38, "pf": 1.75, "wr_pct": 59.2, "h1_net_r": 3.39, "h2_net_r": 11.99}, "ob1h_room_055_screen": {"n": 36, "net_r": 17.15, "pf": 2.38, "rej_n": 13, "rej_exp": -0.14, "h1_net_r": 4.17, "h2_net_r": 12.98}, "fvg_age_le_6_screen": {"n": 46, "net_r": 16.37, "pf": 1.88, "rej_n": 3, "rej_exp": -0.33}}`
- Artifacts: `scratch/inspect_x11_23h.py`, `scratch/analyze_x11_from_manifest.py`, `scratch/check_x11_bottom_features.py`
- Kết luận: Lenh SELL X11 luc 23:00 VN 31/12 (e=3570.82, SL=3586.88, TP=3549.26, -1R) la lenh duoi xa FVG nhat ca nam (chase=1.98ATR < 2.0, fvg_age=8 nen=45m, nguoc 1H=BUY, sat Bullish OB 1H 0.72R). Sang loc 1Y (n=49): align_1h, siet chase<=1.75, RSI5, Dealing Range deu co RejExp>0 (cat nham lenh thang); chi co min_opposing_htf_ob_room_r (0.40-0.55R, PF 1.75->2.38, duong ca H1&H2) va fvg_age<=6 la co trien vong.
- Cấu hình chốt (effective_runtime): X11=`4cc9a6ae83962297`

## 2026-12-31 19:29 UTC — [plateau] X11 True Live-Parity 1Y Plateau Test: min_opposing_htf_ob_room_r & max_fvg_age_bars (X11) — `REJECTED`
- ID: `rj_20261231T192952Z_b55dfe` | Applied: `False` | Commit: `c0c4849` | Review sau: `2027-01-30`
- Giả thuyết: Kiem dinh 5 cong chong overfit tren True Live-Parity 1Y (2026-01-01..2026-12-31) cho X11: (A) min_opposing_htf_ob_room_r [0.35..0.75] va (B) max_fvg_age_bars [5..8] nham chan lenh short day kieu 31/12 23:00 VN.
- Tham số kiểm định: `min_opposing_htf_ob_room_r=[0.35,0.45,0.55,0.65,0.75]; max_fvg_age_bars=[5,6,7,8]`
- Số liệu: `{"baseline_1y": {"n": 49, "net_r": 15.36, "pf": 1.75, "wr_pct": 59.2, "max_dd_r": 4.12, "h1_net_r": 3.37, "h2_net_r": 11.99, "aug15_net_r": 10.13}, "ob_room_035_045": {"n": 43, "net_r": 12.2, "delta_r": -3.16, "pf": 1.65, "wr_pct": 58.1, "max_dd_r": 4.31, "rej_exp": 0.13}, "ob_room_055_075": {"n": 42, "net_r": 10.95, "delta_r": -4.42, "pf": 1.59, "wr_pct": 57.1, "max_dd_r": 4.54, "h1_net_r": 1.04, "h2_net_r": 9.91, "rej_exp": 0.13}, "fvg_age_le_5": {"n": 43, "net_r": 13.25, "delta_r": -2.11, "pf": 1.71, "rej_n": 6, "rej_exp": 0.35}, "fvg_age_le_6_7": {"n": 46, "net_r": 16.35, "delta_r": 0.99, "pf": 1.88, "wr_pct": 60.9, "max_dd_r": 4.12, "h1_net_r": 2.33, "h2_net_r": 14.02, "rej_n": 3, "rej_exp": -0.33}}`
- Artifacts: `scratch/x11_ab_plateau_rnd.py`, `scratch/x11_fast_plateau.py`
- Kết luận: REJECTED ca 2 ung vien, giu nguyen 100% code production va SQLite SSOT cho X11: (A) min_opposing_htf_ob_room_r [0.35..0.75] truot nang tren True Live-Parity (-3.16R den -4.42R, PF 1.75->1.59, DD 4.12R->4.54R, RejExp=+0.13R) do unbroken OB 1H/4H chan nham lenh thang va day sang lenh thay the kem hon; (B) max_fvg_age_bars truot Plateau (<=5 am -2.11R, <=8 am -1.04R, chi 2 diem 6-7 duong +0.99R tren n_rej=3, H1 giam -1.04R) nen la REJECTED_SPIKE.
- Cấu hình chốt (effective_runtime): X11=`4cc9a6ae83962297`

## 2027-01-01 09:33 UTC — [parity_investigation] Wave 4 & Wave 5 Multi-Subagent Code Audit, Live-Backtest Parity & Shields Hardening (ALL) — `ADOPTED`
- ID: `rj_20270101T093303Z_5178b8` | Applied: `True` | Commit: `c0c4849` | Review sau: `2027-01-15`
- Giả thuyết: Auditing core strategy/shields/vector_core/API/CLI/ops modules and Live-Backtest parity eliminates hidden off-by-one, PIT exclude_currencies drift, spread-gate zone burning, tz-naive shifts, NaN/Inf crashes, and Windows concurrency bugs without mutating validated strategy rules.
- Tham số kiểm định: `Live-Backtest parity (swing slicing, entry tick snapping, spread-gate ordering, PIT exclude_currencies, UTC timestamp parsing), NaN/Inf/bool fail-closed guards, Windows atomic lock & SQLite URI quoting`
- Tham số được chứng minh: `Parity fixes synced 1:1 across app/ and scripts/backtest_live_parity.py with 109 new Wave 4+5 unit & cross-QA tests (0 strategy threshold/parameter changes)`
- Kết luận: Completed Wave 4 (4 subagents) and Wave 5 (5 subagents) deep audit and cross-QA verification: fixed off-by-one swing slicing in _scan_broken_liq_pools_fast/backtest_sfp_flow, 3-way entry tick snapping parity, spread-gate ordering before seen_zones/used_windows/seen_ote_zones mutation, PIT exclude_currencies persistence/filtering in map_plan_archive, UTC-safe _to_utc_msc, check_max_spread_gate fail-closed stop_loss_dist, resolve_effective_trade_risk_fraction fail-closed validation, econ_calendar multi-currency yellow holiday & red-tier merge priority, Windows lock-stealing & sqlite_readonly_uri escaping, and O(Z)/O(log N) pure-equivalence optimizations. All shift-left, --no-comments, strict ruff checks pass.
- Cấu hình chốt (effective_runtime): B1=`b762ddc1d2af7e82`, B10=`d0ff8bc6982150a5`, B11=`75d13e3437d5fb15`, B12=`31125317a84a9891`, B2=`80bc2c1df15f41c1`, B3=`62d1f48c631e3255`, B4=`cba0b49848f05527`, B5=`57533fcf129922fa`, B6=`c5d3a7284979f178`, B7=`8794376d59d39ad0`, B8=`f5b67ab0ff6eb930`, B9=`ba77160622450f1d`, E1=`10fe4fbc3c41f1b2`, E2=`87a63c0440bccd66`, E3=`8f2cbac964d0189c`, G1=`577d34bd4088ff9e`, G2=`bfced1a3f653d493`, G4=`a0b0f04df4d7e068`, J1=`4cd4a761a63364ea`, O1=`e1ce2d01594e0c7e`, O2=`7078eb29971c6647`, O3=`e08a3d99cc057d75`, T1=`7e690010b265c09c`, X1=`0aca181feac3ba76`, X10=`7202a0ea2d8c8ce2`, X11=`4cc9a6ae83962297`, X2=`35212c5c0e315a67`, X3=`c35f8d3806e2285f`, X4=`848e350bf73ef615`, X5=`1f4c94898a074c89`, X6=`5dda0028a167d205`, X7=`88fa8eb0ed9080a4`, X8=`87383e1ed36b8e32`, X9=`97f4a22aeed0d951`

## 2027-01-01 11:33 UTC — [deep_audit] Wave 6 bug-hunt multi-domain (không đổi tham số chiến lược) (ALL) — `IN_PROGRESS`
- ID: `rj_20270101T113355Z_170a19` | Applied: `False` | Commit: `b5a8553` | Review sau: `2027-01-15`
- Giả thuyết: Rà soát 5 miền tìm lỗi ẩn NaN/Inf/fail-open/parity; sửa code thuần kỹ thuật, không đổi ngưỡng
- Tham số kiểm định: `Không đổi tham số; chỉ guard finite/fail-closed, xóa failed_pool_cooldown_hours không dùng khỏi backtest_liq_flip_retest_flow`
- Artifacts: `tests/test_wave6_core_parity_fixes.py`
- Kết luận: 5 subagent sửa ~60 file; full suite 1301 test OK; ruff/no-comments sạch; Cross-QA liên miền đang chạy lại. Không thay đổi cấu hình luồng.

## 2027-01-01 13:08 UTC — [deep_audit] Wave 6 Cross-QA hoàn tất & xóa tham số thừa failed_pool_cooldown_hours (ALL) — `ADOPTED`
- ID: `rj_20270101T130810Z_94752f` | Applied: `True` | Commit: `b5a8553` | Review sau: `2027-01-15`
- Giả thuyết: Đối soát liên miền 5 domain Wave 6 và bỏ tham số thừa không làm thay đổi ngưỡng chiến lược
- Tham số kiểm định: `Xóa failed_pool_cooldown_hours khỏi backtest_liq_flip_retest_flow; sửa guard trig_df is None trong _compute_live_sl_tp; đồng bộ _coerce_setting_bool trong llm_audit.save_llm_settings`
- Tham số được chứng minh: `0 thay đổi tham số chiến lược/rủi ro; 141/141 test Wave 6 + parity + experimental_flows pass, full suite 1301+ test OK`
- Artifacts: `tests/test_wave6_cross_qa_verification.py`
- Kết luận: Hoàn tất vòng Cross-QA liên miền Wave 6: bắt thêm 2 lệch liên miền (trig_df is None ở _compute_live_sl_tp và bool() ở save_llm_settings), bỏ failed_pool_cooldown_hours không dùng ở backtest_liq_flip_retest_flow, bổ sung 9 test đối kháng liên miền trong tests/test_wave6_cross_qa_verification.py. Toàn bộ lint, --no-comments và test đều pass.

## 2027-01-01 19:07 UTC — [parity_investigation] B4 lifecycle drift: post-entry config migration (B4) — `INCONCLUSIVE`
- ID: `rj_20270101T190726Z_9c70fd` | Applied: `False` | Commit: `8382940` | Review sau: `2027-01-15`
- Giả thuyết: The matched B4 live/backtest lifecycle comparison may be confounded by a tp_mode change after the live entry; confirm whether that explains BE versus TRAIL.
- Tham số kiểm định: `Existing manifest and ticks only; B4 tp_mode legacy_rr -> tiered_clear_path_dol at 2026-12-28T07:56:00Z; no new backtest.`
- Artifacts: `scratch/parity_audits/b4_task_20261230.json`
- Kết luận: The live position opened 2026-12-28T02:00:02.533Z; config_ledger records tp_mode legacy_rr -> tiered_clear_path_dol at 07:56:00.896Z. Manifest generated 2026-12-30 uses the later config; audit helper proves config_migrated_after_signal, but matched-pair classification does not apply that check. Existing ticks reached both 85% TP thresholds; lifecycle remains unexplained beyond the config confounder. No strategy change.
- Cấu hình chốt (effective_runtime): B4=`cba0b49848f05527`

## 2027-01-01 23:03 UTC — [config_change] Sync G2 display label with runtime (G2) — `ADOPTED`
- ID: `rj_20270101T230322Z_8c3407` | Applied: `True` | Commit: `8382940` | Review sau: `2027-01-15`
- Giả thuyết: The seed advertises a 4h macro timeframe while runtime G2 and macro_tf use 2h; synchronize the display label without changing strategy parameters.
- Tham số kiểm định: `name: 15m/1h/4h -> 15m/1h/2h; no strategy parameters changed`
- Tham số được chứng minh: `Display name only; runtime macro_tf remains 2h and all strategy parameters remain unchanged`
- Artifacts: `configs/flows_seed.json`
- Kết luận: Corrected the stale G2 seed display label to match the runtime's actual 2h macro timeframe. No strategy/risk logic or effective trading parameter changed.
- Cấu hình chốt (effective_runtime): G2=`bfced1a3f653d493`

## 2027-01-01 23:35 UTC — [deep_audit] Audit follow-up 2027-01-02: guarded full-suite test isolation & independent code review (ALL) — `ADOPTED`
- ID: `rj_20270101T233521Z_c1965b` | Applied: `True` | Commit: `8382940` | Review sau: `2027-01-15`
- Giả thuyết: Running all 1321 tests under an improved repository-data write guard and independent read-only review will surface and eliminate remaining test data-mutation leaks without altering any strategy or risk parameters
- Tham số kiểm định: `Zero strategy/risk/parity parameter changes; read-only SQLite URI in env_settings.resolve_default_symbol, DEFAULT_REPORTS_DIR isolation, journal_path isolation, map archive and tuning backfill/run test isolation, plus 3 Low review polish fixes`
- Tham số được chứng minh: `0 strategy/risk/parity changes; 1321-test guarded discovery (0 failures, 1 guard-caught SQLite leak fixed); 133/133 fixed/new test verification with 0 guard events; independent review 0 Blockers / 0 Medium`
- Artifacts: `reports/audit_follow_up_2027-01-02.md`
- Kết luận: Completed all actionable items from reports/audit_follow_up_2027-01-02.md: attributed all 282 guard events from the 1321-test run, eliminated every real mutation leak (SQLite, reports/trade_history.md, data/map_plan_history, tuning/live_journal.jsonl, tuning_run regime lock), confirmed FLOW_X2_signals.parquet untouched, completed independent read-only review and applied 3 Low polish fixes, kept live lifecycle fallback, B4 INCONCLUSIVE parity, and dirty user data untouched.
- Cấu hình chốt (effective_runtime): B1=`b762ddc1d2af7e82`, B10=`d0ff8bc6982150a5`, B11=`75d13e3437d5fb15`, B12=`31125317a84a9891`, B2=`80bc2c1df15f41c1`, B3=`62d1f48c631e3255`, B4=`cba0b49848f05527`, B5=`57533fcf129922fa`, B6=`c5d3a7284979f178`, B7=`8794376d59d39ad0`, B8=`f5b67ab0ff6eb930`, B9=`ba77160622450f1d`, E1=`10fe4fbc3c41f1b2`, E2=`87a63c0440bccd66`, E3=`8f2cbac964d0189c`, G1=`577d34bd4088ff9e`, G2=`bfced1a3f653d493`, G4=`a0b0f04df4d7e068`, J1=`4cd4a761a63364ea`, O1=`e1ce2d01594e0c7e`, O2=`7078eb29971c6647`, O3=`e08a3d99cc057d75`, T1=`7e690010b265c09c`, X1=`0aca181feac3ba76`, X10=`7202a0ea2d8c8ce2`, X11=`4cc9a6ae83962297`, X2=`35212c5c0e315a67`, X3=`c35f8d3806e2285f`, X4=`848e350bf73ef615`, X5=`1f4c94898a074c89`, X6=`5dda0028a167d205`, X7=`88fa8eb0ed9080a4`, X8=`87383e1ed36b8e32`, X9=`97f4a22aeed0d951`

## 2027-01-02 02:42 UTC — [deep_audit] Khởi chạy thực nghiệm R&D & Backtest True Live-Parity 34 luồng full năm 2026 (ALL) — `IN_PROGRESS`
- ID: `rj_20270102T024233Z_536cd1` | Applied: `False` | Commit: `20448a9` | Review sau: `2027-01-16`
- Giả thuyết: Đánh giá toàn diện hiệu suất, tính ổn định Walk-Forward H1/H2 và rủi ro danh mục 34 luồng trên dữ liệu full năm 2026 để lập báo cáo tổng kết năm
- Tham số kiểm định: `effective_config runtime hiện hành 34 luồng (2026-01-01 đến 2026-12-31)`
- Artifacts: `scratch/aggregate_2026_annual_report.py`
- Kết luận: Đang chia 4 subagent song song (XAU 11, BTC 12, FX 6, Oil/Nasdaq 4) + J1 đã xong (52 lệnh, PF=0.97, Net=-0.81R). Sẽ chốt mục tổng kết đầy đủ sau khi hợp nhất đủ 34 luồng.
- Cấu hình chốt (effective_runtime): B1=`b762ddc1d2af7e82`, B10=`d0ff8bc6982150a5`, B11=`75d13e3437d5fb15`, B12=`31125317a84a9891`, B2=`80bc2c1df15f41c1`, B3=`62d1f48c631e3255`, B4=`cba0b49848f05527`, B5=`57533fcf129922fa`, B6=`c5d3a7284979f178`, B7=`8794376d59d39ad0`, B8=`f5b67ab0ff6eb930`, B9=`ba77160622450f1d`, E1=`10fe4fbc3c41f1b2`, E2=`87a63c0440bccd66`, E3=`8f2cbac964d0189c`, G1=`577d34bd4088ff9e`, G2=`bfced1a3f653d493`, G4=`a0b0f04df4d7e068`, J1=`4cd4a761a63364ea`, O1=`e1ce2d01594e0c7e`, O2=`7078eb29971c6647`, O3=`e08a3d99cc057d75`, T1=`7e690010b265c09c`, X1=`0aca181feac3ba76`, X10=`7202a0ea2d8c8ce2`, X11=`4cc9a6ae83962297`, X2=`35212c5c0e315a67`, X3=`c35f8d3806e2285f`, X4=`848e350bf73ef615`, X5=`1f4c94898a074c89`, X6=`5dda0028a167d205`, X7=`88fa8eb0ed9080a4`, X8=`87383e1ed36b8e32`, X9=`97f4a22aeed0d951`

## 2027-01-02 03:18 UTC — [rnd] Review & Backtest Dual SuperTrend (10,4)+(10,1.5) tren XAUUSD 2026 (ALL) — `REJECTED`
- ID: `rj_20270102T031818Z_92f4b9` | Applied: `False` | Commit: `20448a9` | Review sau: `2027-01-16`
- Giả thuyết: Danh gia chi bao Scalper Dual SuperTrend (10,4)+(10,1.5) tren XAUUSD M1/M5/M15 voi spread thuc te 0.22 USD (22 pts) so voi 0.00 USD
- Tham số kiểm định: `ST_slow=(10,4), ST_fast=(10,1.5) hl2 & close(UTBot), spread=0.00 vs 0.22, TF=M1/M5/M15`
- Artifacts: `scratch/backtest_dual_supertrend_review.py`
- Kết luận: Tren M1 (351k nen 2026) voi spread 0.22: All_Signals PF 0.92 (-1268.7R), With_Cloud PF 0.93 (-402.8R), UTBot PF 0.94 (-392.2R) - bi spread va whipsaw giet chet. Tren M5 van am/hoa von (PF 0.97-1.05). Chi rieng M15 B3_CloudSL_Trailing dat PF 1.34 (+76.9R, MaxDD 18.0R, H1 +39.5R / H2 +37.4R) nho chi phi spread nho va giong song theo cloud (10,4). Khong ap dung vao he thong.

## 2027-01-02 03:29 UTC — [deep_audit] Tổng kết thực nghiệm R&D & Backtest True Live-Parity 34 luồng full năm 2026 (ALL) — `MONITOR`
- ID: `rj_20270102T032920Z_9becc6` | Applied: `False` | Commit: `20448a9` | Review sau: `2027-01-16`
- Giả thuyết: Kiểm định toàn diện hiệu suất, Walk-Forward H1/H2, Portfolio Replay và độ trung thực nguồn giá TICK vs OHLC cho 34 luồng năm 2026
- Tham số kiểm định: `effective_config runtime 34 luồng (2026-01-01 đến 2026-12-31, loại 1 lệnh 2027-01-01 của B11)`
- Số liệu: `{"all_34_independent": {"n": 2869, "wr_pct": 51.43, "pf": 1.254, "net_r": 366.18, "max_dd_r": 66.99}, "tick_exact": {"n": 2387, "wr_pct": 50.7, "pf": 1.21, "net_r": 251.3}, "ohlc_fallback": {"n": 482, "wr_pct": 55.0, "pf": 1.52, "net_r": 114.88}, "portfolio_all34": {"accepted": 2867, "net_r": 366.55, "max_dd_pct": 79.89}, "portfolio_live14": {"accepted": 1196, "net_r": 116.26, "max_dd_pct": 77.85}, "portfolio_core18_wf": {"accepted": 1647, "net_r": 311.37, "max_dd_pct": 36.38}}`
- Artifacts: `reports/annual_2026_34_flows_report.md`, `scratch/annual_2026_summary.json`
- Kết luận: Hoàn tất 34/34 luồng full năm 2026 (30/34 dương, Net +366.18R, PF 1.25). Phát hiện 2 rủi ro lớn: (1) Danh mục LIVE (14 luồng) quá lệch sang XAU gây MaxDD 77.85% trong H1 trong khi PAPER tạo +250.29R (MaxDD 46.69%); (2) 4 luồng XAU LIVE (X3, X10, X7, X4) thực chất âm trên TICK-EXACT (-22.07R) bị che lấp bởi OHLC fallback. Đề xuất thăng hạng B11/B3/B9/B7/B12/B6/E3/E1/G4, hạ cấp X3/X10/X7/X4 và đại tu B5/G2/J1.
- Cấu hình chốt (effective_runtime): B1=`b762ddc1d2af7e82`, B10=`d0ff8bc6982150a5`, B11=`75d13e3437d5fb15`, B12=`31125317a84a9891`, B2=`80bc2c1df15f41c1`, B3=`62d1f48c631e3255`, B4=`cba0b49848f05527`, B5=`57533fcf129922fa`, B6=`c5d3a7284979f178`, B7=`8794376d59d39ad0`, B8=`f5b67ab0ff6eb930`, B9=`ba77160622450f1d`, E1=`10fe4fbc3c41f1b2`, E2=`87a63c0440bccd66`, E3=`8f2cbac964d0189c`, G1=`577d34bd4088ff9e`, G2=`bfced1a3f653d493`, G4=`a0b0f04df4d7e068`, J1=`4cd4a761a63364ea`, O1=`e1ce2d01594e0c7e`, O2=`7078eb29971c6647`, O3=`e08a3d99cc057d75`, T1=`7e690010b265c09c`, X1=`0aca181feac3ba76`, X10=`7202a0ea2d8c8ce2`, X11=`4cc9a6ae83962297`, X2=`35212c5c0e315a67`, X3=`c35f8d3806e2285f`, X4=`848e350bf73ef615`, X5=`1f4c94898a074c89`, X6=`5dda0028a167d205`, X7=`88fa8eb0ed9080a4`, X8=`87383e1ed36b8e32`, X9=`97f4a22aeed0d951`

## 2027-01-02 03:42 UTC — [config_change] Tái cân bằng danh mục LIVE ⇄ PAPER Đợt 1 (2026 Full-Year True Live-Parity) (X3, X10, X7, X4, X5, B1, B11, B3, B9, E1, G4, E3) — `ADOPTED`
- ID: `rj_20270102T034248Z_26a868` | Applied: `True` | Commit: `20448a9` | Review sau: `2027-01-16`
- Giả thuyết: Hạ 4 luồng XAU âm trên TICK-EXACT (X3, X10, X7, X4) cùng 2 luồng kéo DD/SL Drift mạnh (X5, B1) và thăng hạng phân kỳ Đợt 1 nhóm đa tài sản BOTH_POS (B11, B3, B9, E1, G4; hoãn E3 do Open-Position Lock) sẽ giảm mạnh MaxDD danh mục LIVE và tăng lợi nhuận thực trên tick trong khi giữ Peak Risk <= 10%.
- Tham số kiểm định: `LIVE_CURRENT_14 vs DEMOTE_4XAU_ONLY_10 vs PROPOSED_20 vs PROPOSED_NO_X5_B1_18 vs WAVE1_BALANCED_14 vs TICK_CORE_WF_14`
- Tham số được chứng minh: `live_mode=False cho X3,X10,X7,X4,X5,B1; live_mode=True cho B11,B3,B9,E1,G4; E3 giữ PAPER do Open-Position Lock (position_id=2bd34651-0f2e-4aad-a007-c71f8cec9fb7)`
- Số liệu: `{"baseline_live_14": {"all_net_r": 116.25, "all_max_dd_pct": 77.85, "tick_net_r": 39.3, "tick_max_dd_pct": 87.47, "peak_risk_pct": 10.0}, "wave1_balanced_14": {"all_net_r": 227.22, "all_max_dd_pct": 28.81, "tick_net_r": 184.32, "tick_max_dd_pct": 34.04, "peak_risk_pct": 10.0}, "proposed_20": {"all_net_r": 293.94, "all_max_dd_pct": 40.06, "tick_net_r": 240.18, "tick_max_dd_pct": 42.72, "peak_risk_pct": 14.0}}`
- Artifacts: `reports/annual_2026_34_flows_report.md`
- Kết luận: Đã đồng bộ live_mode trên SQLite và configs/flows_seed.json cho 11 luồng sạch vị thế (hạ X3, X10, X7, X4, X5, B1; nâng B11, B3, B9, E1, G4 -> 13 luồng LIVE đa tài sản: 6 XAU, 5 BTC, 1 EUR, 1 GBP). Giữ E3 ở PAPER do Open-Position Lock; dự kiến nâng E3 ngay khi đóng lệnh và đánh giá Đợt 2 (B7, B12, B6, E2) sau 14 ngày.
- Cấu hình chốt (effective_runtime): B1=`b762ddc1d2af7e82`, B11=`75d13e3437d5fb15`, B3=`62d1f48c631e3255`, B9=`ba77160622450f1d`, E1=`10fe4fbc3c41f1b2`, E3=`8f2cbac964d0189c`, G4=`a0b0f04df4d7e068`, X10=`7202a0ea2d8c8ce2`, X3=`c35f8d3806e2285f`, X4=`848e350bf73ef615`, X5=`1f4c94898a074c89`, X7=`88fa8eb0ed9080a4`

## 2027-01-02 03:54 UTC — [autopsy] Khởi chạy Autopsy & R&D 2026 True Live-Parity 2 nhóm rủi ro (XAU LIVE + PAPER âm) (X3, X10, X7, X4, X5, B5, G2, J1) — `IN_PROGRESS`
- ID: `rj_20270102T035426Z_0d75be` | Applied: `False` | Commit: `20448a9` | Review sau: `2027-01-16`
- Giả thuyết: Kiểm định giả thuyết SMC First-Principles (opposing HTF OB room, ADX regime, session window, sweep confirm, timeframe overhaul, sl_min_dist) trên dữ liệu 2026 TICK-EXACT
- Tham số kiểm định: `X7/X4/X10/B5/G2/J1/X5/X3 plateau grids`
- Artifacts: `scratch/autopsy_2026_xau.json`, `scratch/autopsy_2026_b5.json`, `scratch/autopsy_2026_g2.json`, `scratch/autopsy_2026_j1.json`
- Kết luận: Đã hoàn tất X-Quang Autopsy toàn bộ 8 luồng (X3, X10, X7, X4, X5, B5, G2, J1) trên manifest full năm 2026; đang chạy chuỗi quét True Live-Parity plateau trong scratch/rnd_2027_8flows/ (task-214).
- Cấu hình chốt (effective_runtime): B5=`57533fcf129922fa`, G2=`bfced1a3f653d493`, J1=`4cd4a761a63364ea`, X10=`7202a0ea2d8c8ce2`, X3=`c35f8d3806e2285f`, X4=`848e350bf73ef615`, X5=`1f4c94898a074c89`, X7=`88fa8eb0ed9080a4`

## 2027-01-02 05:16 UTC — [ab_test] Áp dụng tối ưu 5/5 cổng A/B 2026 cho X10 (ICT Killzone 06-14 UTC) và J1 (D1 ADX=18) (X10, J1) — `ADOPTED`
- ID: `rj_20270102T051654Z_7e7f12` | Applied: `True` | Commit: `475a7f9` | Review sau: `2027-01-16`
- Giả thuyết: X10 (ict_2022 3m) thua -15.37R trên Tick trong phiên NY Lunch/PM (14-20 UTC) nên khóa Killzone Âu-đầu Mỹ 06-14 UTC; J1 (range_mean_reversion) thua ngược xu hướng carry-trade D1 (SELL -6.56R vs BUY +5.75R) nên siết d1_trend_align_adx 25->18.
- Tham số kiểm định: `X10: ob_room [0.75..0.95], chase=1.2, sess [06-14, 07-14, 07-15]; J1: sweep_confirm [lb3..lb5], d1_trend_align_adx [16,18,20,22]`
- Tham số được chứng minh: `X10: session_start_utc=6, session_end_utc=14; J1: d1_trend_align_adx=18.0`
- Artifacts: `scratch/rnd_paper_3flows/winner_manifests/xau_base/run_20270102T051210Z_02631fba.json`, `scratch/rnd_paper_3flows/winner_manifests/xau/run_20270102T050919Z_dd9febdf.json`, `scratch/rnd_paper_3flows/winner_manifests/jpy_base/run_20270102T051426Z_40784d90.json`, `scratch/rnd_paper_3flows/winner_manifests/jpy/run_20270102T050649Z_f7a01ad5.json`
- Kết luận: Cả X10 và J1 vượt trọn vẹn 5/5 cổng A/B trên radartrading_apply_verified_update (đồng bộ 5 tầng SSOT + 101/101 unit test pass): X10 Net +3.72R->+12.62R (Tick -5.65R->+9.72R, PF 1.29, DD 14.46R->5.93R, BOTH_POS, RejExp=-0.151R); J1 Net -0.81R->+4.09R (PF 0.97->1.21, DD 14.44R->9.81R, Drift 2.91R->1.30R, RejExp=-0.350R, 4-pt plateau 16..22).
- Cấu hình chốt (effective_runtime): J1=`82d97a45cccca3e1`, X10=`af7fee0332232957`
- Khóa thay đổi so với snapshot trước: J1: d1_trend_align_adx; X10: session_end_utc, session_start_utc

## 2027-01-02 05:16 UTC — [plateau] Ứng viên plateau 2026 mạnh trên Tick/DD/H1 chờ duyệt (X4 ob_room=0.90, X5 max_macro_adx=25, B5 Wilder RSI 30/70) (X4, X5, B5) — `MONITOR`
- ID: `rj_20270102T051658Z_15d4a5` | Applied: `False` | Commit: `475a7f9` | Review sau: `2027-01-16`
- Giả thuyết: X4 GIVEBACK 39% dùng min_opposing_htf_ob_room_r [0.75..1.05]; X5 SFP ngược trend 4H & SL Drift 5.72R dùng max_macro_adx [22..31]; B5 phân kỳ RSI 38/62 quá nông trên BTC 24/7 nên đưa về chuẩn Wilder 30/70 [26/74..31/69].
- Tham số kiểm định: `X4: ob_room [0.75..1.05], tiered_dol, align_setup; X5: max_macro_adx [22,25,28,31], sl_min [9,10,11]; B5: ob_room [0.75..1.05], double_sweep, 5m/15m/1h, rsi_diff [4..6], wick [1.5..1.8], rsi_extreme [26/74..32/68]`
- Artifacts: `scratch/rnd_paper_3flows/winner_manifests/xau/run_20270102T050919Z_dd9febdf.json`, `scratch/rnd_paper_3flows/winner_manifests/btc/run_20270102T050501Z_7881558a.json`, `scratch/rnd_paper_3flows/parity_btc_plateau.json`
- Kết luận: Cả 3 luồng đều đạt bình nguyên 4-5 điểm rất mạnh trên TICK-EXACT, MaxDD và H1 nhưng bị chặn bởi cổng h2_ok tự động nên giữ nguyên SSOT để xin người dùng phê duyệt: X4 ob_room=0.90 (Full +2.70R->+7.25R, Tick -2.72R->+3.46R, DD 14.85R->8.66R, H2 +15.06R->+13.43R); X5 max_macro_adx=25 (Tick +0.71R->+4.89R BOTH_POS, DD 19.55R->7.90R, Drift 5.72R->1.85R, Full +9.79R->+8.65R do bỏ 8 lệnh OHLC-fallback); B5 rsi_extreme=30/70 (5-pt plateau, Net -5.99R->+5.96R BOTH_POS, PF 0.90->1.20, DD 19.43R->8.38R, H2 +11.27R->+5.10R).
- Cấu hình chốt (effective_runtime): B5=`57533fcf129922fa`, X4=`848e350bf73ef615`, X5=`1f4c94898a074c89`

## 2027-01-02 05:17 UTC — [autopsy] Bác bỏ tối ưu tham số trên X3, X7, G2 — khuyến nghị hạ cấp/tạm dừng (X3, X7, G2) — `REJECTED`
- ID: `rj_20270102T051702Z_8d0be6` | Applied: `False` | Commit: `475a7f9` | Review sau: `2027-01-16`
- Giả thuyết: Kiểm định các bộ lọc SMC (ob_room, align_setup, tiered_dol, session, macro_tf=4h, mss_body, swing_left, sl_min) trên 3 luồng âm nặng X3, X7, G2 năm 2026.
- Tham số kiểm định: `X3: align_setup, tiered_dol, sess [07-14,07-15]; X7: ob_room [0.75..1.05], mss_body=1.6, swing_left=3, sl_min=10, sess_07_14; G2: macro_tf=4h, tiered_dol, body=0.65, ob_room=0.85`
- Artifacts: `scratch/rnd_paper_3flows/parity_gbp.json`
- Kết luận: Giữ nguyên 100% cấu hình và bác bỏ mọi biến thể: X3 (Tick -8.92R, TK_medMFE=0.51R, tốt nhất sess_07_14 chỉ +0.69R n=19); X7 (Tick -4.78R, 9/9 biến thể không đạt Tick PF>=1.15; SL Drift 3.56R/6.48R đến từ 2 kỳ NFP 12:30/13:30 UTC); G2 (WRONG_BIAS_OR_CHASE 70.8%, chuyển 4H/lọc đều âm sâu -7.83R..-17.22R). Khuyến nghị hạ cấp LIVE->PAPER cho X3, X7 và tạm dừng/tắt G2.
- Cấu hình chốt (effective_runtime): G2=`bfced1a3f653d493`, X3=`c35f8d3806e2285f`, X7=`88fa8eb0ed9080a4`

## 2027-01-02 05:24 UTC — [plateau] Áp dụng theo phê duyệt người dùng: B5 Wilder RSI 30/70, X4 ob_room=0.90, X5 max_macro_adx=25 (B5, X4, X5) — `ADOPTED`
- ID: `rj_20270102T052441Z_a3e4dd` | Applied: `True` | Commit: `475a7f9` | Review sau: `2027-01-16`
- Giả thuyết: Áp dụng 3 ứng viên bình nguyên 4-5 điểm đã chứng minh tăng mạnh TICK-EXACT, PF, H1 và giảm 42%-60% MaxDD sau khi người dùng phê duyệt đánh đổi nhẹ H2/OHLC.
- Tham số kiểm định: `B5: rsi_extreme [26/74..32/68]; X4: min_opposing_htf_ob_room_r [0.75..1.05]; X5: max_macro_adx [22,25,28,31]`
- Tham số được chứng minh: `B5: rsi_extreme_low=30.0, rsi_extreme_high=70.0; X4: min_opposing_htf_ob_room_r=0.90; X5: max_macro_adx=25.0`
- Artifacts: `scratch/rnd_paper_3flows/winner_manifests/btc/run_20270102T050501Z_7881558a.json`, `scratch/rnd_paper_3flows/winner_manifests/xau/run_20270102T050919Z_dd9febdf.json`
- Kết luận: Đã đồng bộ 5 tầng SSOT qua radartrading_apply_verified_update cho B5 (30/70: -6.06R->+5.96R BOTH_POS, DD -57%), X4 (ob_room=0.90: Tick -2.72R->+3.46R, PF 1.31, DD -42%), X5 (max_macro_adx=25: Tick +0.71R->+4.89R BOTH_POS, DD -60%, SL Drift -68%).
- Cấu hình chốt (effective_runtime): B5=`bf86493be2700fa5`, X4=`a57f41f2879d3d79`, X5=`dc02bce42da96dd9`
- Khóa thay đổi so với snapshot trước: B5: rsi_extreme_high, rsi_extreme_low; X4: min_opposing_htf_ob_room_r; X5: max_macro_adx

## 2027-01-02 05:24 UTC — [config_change] Hạ cấp LIVE->PAPER (X3, X7) và tạm dừng G2 theo phê duyệt người dùng (X3, X7, G2) — `ADOPTED`
- ID: `rj_20270102T052444Z_219b13` | Applied: `True` | Commit: `475a7f9` | Review sau: `2027-01-16`
- Giả thuyết: X3 (-8.92R Tick), X7 (-4.78R Tick) không vượt cổng Tick PF>=1.15 qua mọi biến thể; G2 (-5.69R, WRONG_BIAS 70.8%) không hợp vi cấu trúc GBPUSD.
- Tham số kiểm định: `X3: live_mode=false; X7: live_mode=false; G2: enabled=false`
- Tham số được chứng minh: `X3: live_mode=false; X7: live_mode=false; G2: enabled=false`
- Kết luận: Đã hạ X3, X7 từ LIVE xuống PAPER và tạm dừng (enabled=false) G2 qua radartrading_apply_verified_update (đồng bộ SQLite + flows_seed.json + Config Ledger + Agent Bus).
- Cấu hình chốt (effective_runtime): G2=`bfced1a3f653d493`, X3=`c35f8d3806e2285f`, X7=`88fa8eb0ed9080a4`

