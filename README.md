# BÀI TẬP 04 (GIỮA KỲ) – DISTRIBUTED LEADER ELECTION SIMULATOR

## 1. Thông tin chung

| Mục | Thông tin |
|---|---|
| Trường | Học viện Công nghệ Bưu chính Viễn thông – Phân viện Thành phố Hồ Chí Minh |
| Khoa | Công nghệ Thông tin 2 |
| Học phần | INT1405 – Hệ thống Phân tán (Nhóm 2) |
| Giảng viên hướng dẫn | Lê Hà Thanh |
| Họ và tên | Trần Ngọc Tiến |
| Mã sinh viên | N23DCCN062 |
| Lớp | D23CQCNPM01-N |
| Email trường | n23dccn062@student.ptithcm.edu.vn |

- **[Báo cáo Thiết kế Kiến trúc 2 trang (PDF)](Design_Report_Lab04.pdf)**
- **[Bài làm câu hỏi cuối Lecture 04 (PDF)](Cau_hoi_lecture04.pdf)**

## 2. Mô tả bài tập

### Đề bài gốc

> Lecture 04, slide 36–37, *Practical Programming Lab: Distributed Leader Election* (*Group 2 – Midterm Exam Labs*)
>
> Architecture & Core Technical Task:
> 5 socket processes (`P1..P5`) implementing Bully or Ring election with coordinator crash injection (`P5` terminated).
>
> Key Deliverables:
> - Executable simulator code (Python, Java, or Go – Multi-threaded Sockets).
> - Console trace output log showing `ELECTION`, `OK`, and `COORDINATOR` messages.
> - 2-page architectural design report covering message complexity and edge cases.
>
> 1. Khởi tạo 5 tiến trình nút (`P1..P5`) giao tiếp qua socket.
> 2. Cài đặt thuật toán bầu chọn **Bully** (và bổ sung **Ring** để đối chiếu độ phức tạp thông điệp).
> 3. Tiêm lỗi bằng cách dừng tiến trình của Coordinator `P5` đang hoạt động.
> 4. Kiểm chứng các nút còn lại tự động phát hiện timeout qua heartbeat và bầu ra Leader mới là `P4`.

### Diễn giải và mục tiêu

Bài thi giữa kỳ xây dựng cụm 5 tiến trình chạy TCP socket độc lập (`P1..P5`) nhằm kiểm chứng cơ chế tự phát hiện sự cố Coordinator bằng heartbeat, chuyển trạng thái theo máy trạng thái hữu hạn (FSM) của thuật toán **Bully** để bầu `P4` thay thế `P5`, và xử lý các tình huống biên như nhiều nút cùng phát động bầu, sự cố dây chuyền (`P5 -> P4 -> P3`), phục hồi nút cũ (`P5` giành lại quyền điều phối) hay thông điệp `COORDINATOR` đến sớm. Bên cạnh đó, thuật toán **Ring Election** cũng được cài đặt trên cùng tầng TCP socket để đo đạc và so sánh thực nghiệm độ phức tạp thông điệp với Bully từ `N = 3` đến `N = 7`.

## 3. Cơ sở lý thuyết

| Khái niệm | Vai trò trong bài |
|---|---|
| Leader Election | Chọn duy nhất một nút sống có ID ưu tiên lớn nhất làm điều phối viên (`Coordinator`) khi nút hiện tại gặp sự cố. |
| Bully Algorithm | Khi phát hiện lỗi, `Pi` gửi `ELECTION` tới các nút có ID lớn hơn. Nhận `OK` thì lùi bước chờ `COORDINATOR`; không có phản hồi thì tự xưng Leader và phát `COORDINATOR` tới các nút nhỏ hơn. |
| Ring Election | Tổ chức nút thành vòng logic một chiều. Thông điệp `RING_ELECTION` đi trọn một vòng tích lũy ID sống, sau đó `RING_COORDINATOR` thông báo nút có ID lớn nhất. |
| Automated Failure Detection | Mỗi Follower gửi `PING` định kỳ theo chu kỳ heartbeat; mất liên tiếp `max_missed` lần (timeout hoặc từ chối kết nối) sẽ kích hoạt bầu chọn. |
| Rào chắn thế hệ (`election_epoch`) | Ngăn luồng bầu cũ (chưa thoát vòng lặp RPC) ghi đè trạng thái sai sau khi nút đã chấp nhận `COORDINATOR` mới. |
| Độ phức tạp thông điệp | Bully Best: `N − 1` (`O(N)`); Bully Worst: `N² − N − 1` (`O(N²)`); Ring: luôn bằng `2 × N_alive` (`O(N)`). |

## 4. Thiết kế kiến trúc hệ thống

### Sơ đồ cụm 5 tiến trình TCP socket (kịch bản P5 sập)

```mermaid
flowchart LR
    P1["P1 (FOLLOWER)"]
    P2["P2 (Init · Timeout)"]
    P3["P3 (Reply OK)"]
    P4["P4 (NEW LEADER)"]
    P5["P5 (CRASHED)"]
    P2 -->|"ELECTION"| P3
    P2 -->|"ELECTION"| P4
    P3 -->|"ELECTION / OK"| P4
    P4 -.->|"timeout"| P5
    P4 -->|"COORDINATOR"| P1
    P4 -->|"COORDINATOR"| P2
    P4 -->|"COORDINATOR"| P3
```

### Trình tự bầu chọn chuẩn (`P5` sập, `P2` phát hiện, `P4` thắng)

```mermaid
sequenceDiagram
    participant P1 as P1
    participant P2 as P2
    participant P3 as P3
    participant P4 as P4
    participant P5 as P5 (Coordinator)
    Note over P5: Active Leader P5 terminated
    P2->>P5: PING (heartbeat fail x2)
    P2->>P3: ELECTION
    P3-->>P2: OK
    P2->>P4: ELECTION
    P4-->>P2: OK
    P2--xP5: ELECTION (timeout/refused)
    P3->>P4: ELECTION
    P4-->>P3: OK
    P4--xP5: ELECTION (timeout/refused)
    Note over P4: P4 -> NEW LEADER
    P4->>P1: COORDINATOR (P4)
    P4->>P2: COORDINATOR (P4)
    P4->>P3: COORDINATOR (P4)
```

| Thành phần | Mã nguồn | Trách nhiệm |
|---|---|---|
| Tầng truyền thông TCP | `transport.py` (`ThreadingNodeServer`, `send_rpc`, `QueueLogger`, `MessageMetrics`) | Đóng gói khung 4 byte + JSON UTF-8, phục vụ đa luồng, ghi log tuần tự qua hàng đợi và đếm thông điệp an toàn luồng. |
| Cụm Bully & FSM | `bully_node.py` (`NodeState`, `BullyNode`, `BullyCluster`) | 5 trạng thái (`FOLLOWER`, `ELECTION`, `WAITING_COORDINATOR`, `LEADER`, `CRASHED`), heartbeat tự động, `election_epoch`, `crash()` và `recover_node()`. |
| Cụm Ring đối chiếu | `ring_node.py` (`RingNode`, `RingCluster`) | Chuyển tiếp `RING_ELECTION` và `RING_COORDINATOR`, tự bỏ qua nút chết và tách riêng `RING_PROBE_FAIL`. |
| Kịch bản & Kiểm thử | `demo.py`, `test_lab04.py` | Chạy bảy phần demo, gồm benchmark và ba tình huống trên cụm năm tiến trình. |

## 5. Giao thức thông điệp và xử lý tình huống biên

Mỗi thông điệp TCP gồm 4 byte độ dài big-endian (tối đa `65536` byte) kèm payload JSON UTF-8:

| Loại | Cấu trúc JSON chính | Hành vi FSM |
|---|---|---|
| `PING` / `PONG` | `{"type":"PING","from":i}` | Phát hiện sự cố Leader sau `max_missed = 2` lần thất bại liên tiếp (`T_hb = 100 ms`, `T_rpc = 180 ms`). |
| `ELECTION` | `{"type":"ELECTION","from":i}` | Nút có ID lớn hơn trả `OK` và tự phát động bầu chọn nếu chưa tham gia. |
| `OK` | `{"type":"OK","from":j}` | Nút nhỏ hơn chuyển sang `WAITING_COORDINATOR` với hạn chờ `coord_wait_timeout = 600 ms`. |
| `COORDINATOR` | `{"type":"COORDINATOR","leader":i}` | Chấp nhận nếu `leader >= node_id` (tăng `election_epoch`); phản bác `CHALLENGED` nếu `leader < node_id`. |
| `RING_ELECTION` / `RING_COORDINATOR` | `{"initiator":s,"candidates":[...]}` | Đi trọn một vòng qua các nút sống, bầu `max(candidates)`. |

Phân tích chi phí thông điệp, xử lý lỗi và giới hạn khi mạng phân vùng nằm trong [báo cáo thiết kế hai trang](Design_Report_Lab04.pdf).

## 6. Công nghệ sử dụng

- **Python 3.10+ (thư viện chuẩn):** `socket`, `socketserver`, `threading`, `queue`, `json`, `enum`, `time`, `unittest`.
- **GitHub Actions:** Chạy demo và unittest với Python 3.12 trên Ubuntu qua `.github/workflows/macos.yml`.

## 7. Cấu trúc thư mục

```text
INT1405-Lab04/
├── transport.py                 # TCP framing 4-byte + JSON, QueueLogger, MessageMetrics
├── bully_node.py                # Thuật toán Bully, FSM, heartbeat và election_epoch
├── ring_node.py                 # Thuật toán Ring đối chiếu định lượng
├── demo.py                      # Chạy cả bảy phần, gồm benchmark N=3..7
├── process_demo.py              # 5 PID, TCP giữa các nút Bully
├── test_processes.py            # Dừng tiến trình và kiểm tra hội tụ
├── test_lab04.py                # 7 bài kiểm thử tích hợp TCP socket thật
├── results/
│   ├── demo_trace.txt           # Nhật ký đầy đủ 7 phần chạy demo.py
│   ├── unit_tests.txt           # Nhật ký chạy 8 kiểm thử
│   └── benchmark.json           # Số liệu đo số thông điệp N=3..7
├── screenshots/                 # 6 ảnh chụp màn hình nền đen chữ trắng
├── Design_Report_Lab04.pdf      # Báo cáo thiết kế kiến trúc 2 trang (A4)
├── Cau_hoi_lecture04.pdf        # Bài làm câu hỏi cuối Lecture 04
├── .github/workflows/macos.yml
└── README.md
```

## 8. Hướng dẫn cài đặt

Cài đặt [Python 3.10 trở lên](https://www.python.org/downloads/). Chương trình chạy hoàn toàn bằng thư viện chuẩn nên không cần cài thêm thư viện ngoài.

```sh
git clone https://github.com/n23dccn062-ngoctien/INT1405-Lab04.git
cd INT1405-Lab04
```

## 9. Hướng dẫn chạy chương trình

| Mục đích | Windows | macOS và Linux |
|---|---|---|
| Chạy toàn bộ mô phỏng & benchmark | `py demo.py` | `python3 demo.py` |
| Chạy kiểm thử tự động | `py -m unittest -v` | `python3 -m unittest -v` |

Để chạy riêng bài bầu chọn năm tiến trình, dùng `py process_demo.py` trên Windows hoặc `python3 process_demo.py` trên macOS/Linux. Phần 1–4 dùng các nút TCP chạy bằng luồng trong cùng tiến trình để dễ điều khiển lịch khởi xướng và đo số bản tin. Phần 5–7 dùng năm tiến trình con, mỗi tiến trình giữ một bản sao danh bạ và trạng thái riêng. Pipe chỉ dùng để khởi động và đọc kết quả.

Mỗi kịch bản tự cấp cổng TCP loopback trống, chạy các luồng server/heartbeat riêng biệt, sau đó tự đóng socket và thu dọn toàn bộ luồng.

## 10. Kết quả thực nghiệm

### Kịch bản 1. Bully Election chuẩn (`P5` sập, `P2` phát hiện, `P4` thắng)

`P2` mất heartbeat từ `P5`, phát `ELECTION -> P3, P4, P5`. Cả `P3` và `P4` trả `OK`; sau đó `P4` chờ `P5` bị lỗi và tuyên bố `NEW LEADER!`, phát `COORDINATOR` tới `P1, P2, P3`. Tổng cộng `12` thông điệp bầu chọn (`6 ELECTION + 3 OK + 3 COORDINATOR`).

![Trace bầu chọn Bully chuẩn](screenshots/01_bully_election_trace.png)

### Kịch bản 2. Sự cố dây chuyền (`P5 -> P4 -> P3`) và phục hồi (`P5` tái chiếm Leader)

Khi bật heartbeat tự động trên tất cả các nút: `P5` sập thì cả 4 nút cùng timeout và hội tụ về duy nhất `P4`; `P4` sập tiếp thì hội tụ về `P3`; khi `P5` hồi phục trên cổng mới, `P5` tự phát hiện không có nút lớn hơn và giành lại quyền Leader hợp lệ.

![Trace sự cố dây chuyền và phục hồi](screenshots/02_cascade_and_recovery.png)

### Kịch bản 3 & 4. Đối chiếu Ring Election và Benchmark `N = 3..7`

Ring Election vượt qua `P5` đã sập, tích lũy `[2, 3, 4, 1]`, chọn `P4` và hoàn tất vòng với đúng `8` gói tin giao thành công (`2 × 4` nút sống). Số liệu đo thực tế trên cụm TCP socket (`results/benchmark.json`):

| N | Nút sống | Bully Best (`N − 1`) | Bully Worst (`N² − N − 1`) | Ring (`2 × Sống`) |
|---:|---:|---:|---:|---:|
| 3 | 2 | 2 | 5 | 4 |
| 4 | 3 | 3 | 11 | 6 |
| 5 | 4 | 4 | 19 | 8 |
| 6 | 5 | 5 | 29 | 10 |
| 7 | 6 | 6 | 41 | 12 |

![Trace Ring Election và bảng benchmark](screenshots/03_ring_and_benchmark.png)

### Kịch bản 5. Dừng tiến trình P5

Năm PID và năm cổng TCP được in trước khi tiêm lỗi. Sau hai lần thăm dò thất bại, P2 khởi xướng; P4 không nhận OK từ ID cao hơn và phát COORDINATOR. Dòng `Views` tổng hợp trạng thái do từng tiến trình còn sống trả về. PID, cổng và thứ tự các dòng độc lập có thể thay đổi theo lần chạy.

![Năm PID và các nút chấp nhận P4](screenshots/05_process_election.png)

### Kịch bản 6–7. Mất follower và chỉ còn một nút

Dừng P1 trong khi P4 vẫn trả heartbeat: số lần gửi ELECTION của từng nút sống giữ nguyên suốt cửa sổ 750 ms. Sau khi dừng tiếp P3 và P4, P2 tự bầu mình vì không còn ID cao hơn trả lời. Có thể đối chiếu cả hai tình huống trong [nhật ký đầy đủ](results/demo_trace.txt).

![Hai tình huống lỗi sau khi P4 thắng](screenshots/06_follower_and_survivor.png)

### Kết quả unittest

![Kết quả kiểm thử](screenshots/04_unit_tests.png)

## 11. Kiểm thử và xử lý ngoại lệ

Bảy [kiểm thử giao thức](test_lab04.py) và một [kiểm thử đa tiến trình](test_processes.py) đều đạt ([log kiểm thử](results/unit_tests.txt) · [Workflow CI trên Ubuntu](.github/workflows/macos.yml)):

| Mã | Nội dung kiểm thử | Mong đợi | Trạng thái |
|---|---|---|---|
| TC01 | Bully phát hiện lỗi tự động khi `P5` dừng | `P2` timeout, phát `ELECTION/OK/COORDINATOR`, bầu đúng `P4` | Đạt |
| TC02 | Đo chi phí Bully Best và Worst (`N = 5`) | Best đúng `4` gói, Worst đúng `19` gói (`N² − N − 1`) | Đạt |
| TC03 | 3 nút (`P1, P2, P3`) cùng khởi xướng bằng `Barrier(3)` | Hội tụ về đúng 1 Leader duy nhất là `P4` | Đạt |
| TC04 | Sự cố dây chuyền `P5 -> P4 -> P3` rồi hồi phục `P5` | `P4` thắng → `P3` thắng → `P5` giành lại Leader | Đạt |
| TC05 | Nút ID thấp (`P2`) gửi `COORDINATOR` trái phép tới `P4` | `P4` trả `CHALLENGED` và bầu lại về `P5` | Đạt |
| TC06 | Ring Election khi `P5` dừng | Bỏ qua `P5`, bầu `P4` với đúng `8` gói tin | Đạt |
| TC07 | Ring Election khi mất liên tiếp `P4` và `P5` | Vượt qua cả hai nút chết, bầu `P3` với đúng `6` gói tin | Đạt |
| TC08 | Dừng PID của leader, follower và các nút kế tiếp | Năm PID riêng; chuyển từ P5 sang P4 và cuối cùng chỉ còn P2 | Đạt |

*Lưu ý thiết kế:* Bản thử nghiệm đầu tiên gặp lỗi race condition ở `N = 6` khi gói `COORDINATOR` đến `P1` trong lúc luồng `_run_election` của `P1` còn đang chờ timeout trên `P6`, dẫn tới ghi đè ngược sang `WAITING_COORDINATOR`. Cơ chế `election_epoch` đã giải quyết dứt điểm tình huống này.

## 12. Kết luận

Trong phép thử trên loopback, dừng P5 làm các nút còn sống thống nhất P4. Ring dùng hai lượt truyền qua vòng sống khi có một nút khởi xướng. Bully có thể tốn nhiều thông điệp hơn khi nút nhỏ nhất phát động. Các kết quả dựa trên giả định những nút còn sống liên lạc được với nhau. Khi mạng bị chia cắt, timeout không đủ để phân biệt nút đã chết với nút đang bị cô lập.
