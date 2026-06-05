# Hướng dẫn Cấu hình Chạy thực tế với Facebook Graph API & Webhooks

Tài liệu này hướng dẫn chi tiết từng bước chuyển đổi hệ thống từ chế độ giả lập (Mock Mode) sang kết nối trực tiếp với **Facebook Page thật**, nhận sự kiện bình luận trong thời gian thực qua **Facebook Webhooks** và phân tích tự động bằng **Gemini AI**.

---

## 📋 YÊU CẦU CHUẨN BỊ
1. Một **Trang Facebook (Facebook Page)** do bạn làm Quản trị viên (Admin).
2. Tài khoản nhà phát triển **Facebook Developers** đã được xác thực.
3. Công cụ tạo đường hầm HTTPS **Ngrok** (để Facebook có thể gửi Webhook về máy tính local của bạn).
4. Node.js & Docker Desktop đã được cài đặt và đang chạy.

---

## 🛠️ BƯỚC 1: CẤU HÌNH FACEBOOK DEVELOPER APP

### 1. Tạo Ứng dụng Facebook (Facebook App)
1. Truy cập vào [Meta for Developers](https://developers.facebook.com/) và đăng nhập.
2. Chọn **My Apps** (Ứng dụng của tôi) -> **Create App** (Tạo ứng dụng).
3. Chọn loại ứng dụng là **Other** (Khác) hoặc **Business** (Doanh nghiệp), sau đó điền tên ứng dụng và email liên hệ để hoàn thành tạo ứng dụng.

### 2. Thêm sản phẩm Webhooks vào App
1. Tại bảng điều khiển ứng dụng (App Dashboard), tìm mục **Webhooks** và nhấn **Set Up** (Thiết lập).
2. Ở menu đổ xuống, chọn **Page** làm đối tượng theo dõi và bấm **Subscribe to this object** (Đăng ký theo dõi đối tượng này).
3. *Tạm thời để màn hình này ở đó, chúng ta sẽ quay lại cấu hình Callback URL sau khi dựng Ngrok ở Bước 2.*

### 3. Lấy Page Access Token dài hạn (Long-lived Token)
1. Truy cập công cụ [Graph API Explorer](https://developers.facebook.com/tools/explorer/).
2. Trong ô **Meta App**, chọn App bạn vừa tạo.
3. Trong ô **User hoặc Page**, chọn **Get Page Access Token**, cấp quyền cho trang Facebook của bạn.
4. Ở danh sách **Permissions** (Quyền hạn) bên phải, bạn hãy thêm các quyền sau:
   - `pages_manage_metadata`
   - `pages_read_engagement`
   - `pages_messaging`
5. Nhấn **Generate Access Token** để lấy User Token ngắn hạn.
6. Để chuyển sang **Page Token dài hạn (hạn 60 ngày hoặc vĩnh viễn)**, bạn hãy gọi GET API sau (bằng Postman hoặc trình duyệt):
   ```http
   GET https://graph.facebook.com/v20.0/oauth/access_token?  
       grant_type=fb_exchange_token&          
       client_id={app-id}&
       client_secret={app-secret}&
       fb_exchange_token={token-ngan-han-tren}
   ```
   *Trong đó `{app-id}` và `{app-secret}` lấy tại trang cấu hình Basic Settings của ứng dụng.*
7. Kết quả trả về sẽ chứa ô `access_token` dài hạn của Page. Lưu lại mã token này.

---

## ⚡ BƯỚC 2: TẠO ĐƯỜNG HẦM WEBHOOK VỚI NGROK

Vì Facebook chỉ gửi dữ liệu Webhook đến các đường dẫn dạng **HTTPS công khai**, bạn cần công cụ Ngrok để chuyển tiếp dữ liệu về cổng `3001` (cổng chạy `webhook-service`).

1. Mở terminal trên máy tính của bạn và chạy lệnh:
   ```bash
   ngrok http 3001
   ```
2. Ngrok sẽ tạo ra một URL công khai có dạng:
   ```text
   https://xxxx-xxxx-xxxx.ngrok-free.app
   ```
3. Copy đường dẫn **HTTPS** này lại.

---

## 📡 BƯỚC 3: ĐĂNG KÝ WEBHOOK VỚI FACEBOOK

1. Quay trở lại trang cấu hình Webhook của Facebook App ở Bước 1.
2. Nhấn **Subscribe to this object** (hoặc Edit Subscription) và điền:
   - **Callback URL:** `https://xxxx-xxxx-xxxx.ngrok-free.app/webhook` *(đường dẫn Ngrok của bạn + `/webhook`)*
   - **Verify Token:** `my_verify_token_123` *(hoặc mã token tùy chọn bạn cấu hình ở `.env`)*
3. Bấm **Verify and Save**. Hệ thống Facebook sẽ gửi yêu cầu thử nghiệm tới `webhook-service` để xác thực bắt tay.
4. Sau khi kết nối thành công, trong danh sách các sự kiện (Fields), tìm dòng **feed** và bấm **Subscribe** (Đăng ký) để nhận mọi bình luận mới trên Page.

---

## ⚙️ BƯỚC 4: CẬP NHẬT BIẾN MÔI TRƯỜNG (.ENV)

Hãy sửa lại các file `.env` của các dịch vụ để tắt chế độ Mock và truyền dữ liệu thật:

### 1. File [services/backend-api/.env](file:///c:/Users/ASUS/OneDrive/Máy%20tính/fb-api/services/backend-api/.env)
```env
PORT=3000
FB_GRAPH_API_URL=https://graph.facebook.com/v20.0
FB_PAGE_ID=dien_id_page_facebook_cua_ban                 # <--- Thay ID trang của bạn
FB_PAGE_ACCESS_TOKEN=dien_token_fb_page_cua_ban          # <--- Thay Token dài hạn đã lấy ở Bước 1
DATABASE_URL=postgresql://fb_api_user:fb_api_password@localhost:5432/fb_api_db
MOCK_FACEBOOK=false                                      # <--- CHUYỂN THÀNH FALSE ĐỂ CHẠY THẬT
KAFKA_BROKER=localhost:9092
KAFKA_CLIENT_ID=backend-api
KAFKA_GROUP_ID=backend-api-group
REPLY_TOPIC=reply_commands
RETRY_TOPIC=send_retry
FAILED_TOPIC=send_failed
```

### 2. File [services/webhook-service/.env](file:///c:/Users/ASUS/OneDrive/Máy%20tính/fb-api/services/webhook-service/.env)
```env
PORT=3001
KAFKA_BROKER=localhost:9092
KAFKA_TOPIC=raw_events
FB_VERIFY_TOKEN=my_verify_token_123                      # <--- Khớp với Verify Token điền trên Facebook
FB_APP_SECRET=dien_app_secret_facebook_cua_ban           # <--- Lấy trong thiết lập App Facebook Basic
VERIFY_SIGNATURE=true                                    # <--- CHUYỂN THÀNH TRUE ĐỂ BẢO MẬT CHỮ KÝ
```

### 3. File [services/core-service/.env](file:///c:/Users/ASUS/OneDrive/Máy%20tính/fb-api/services/core-service/.env)
```env
KAFKA_BROKER=localhost:9092
KAFKA_TOPIC=raw_events
REPLY_TOPIC=reply_commands
KAFKA_CLIENT_ID=core-service
KAFKA_GROUP_ID=core-service-group
DATABASE_URL=postgresql://fb_api_user:fb_api_password@localhost:5432/fb_api_db
BACKEND_API_URL=http://localhost:3000
GEMINI_API_KEY=dien_key_gemini_ai_cua_ban                # <--- Cung cấp Gemini API Key nếu có
MOCK_AI=false                                            # <--- ĐỔI THÀNH FALSE NẾU CÓ KEY AI THẬT
```

---

## 🏃 BƯỚC 5: KHỞI CHẠY HỆ THỐNG VÀ KIỂM CHỨNG

1. **Khởi động Docker containers (nếu chưa chạy):**
   ```powershell
   docker-compose up -d
   ```

2. **Chạy các dịch vụ (ở các tab terminal riêng biệt):**
   * **Terminal 1 (backend-api):**
     ```powershell
     cd services/backend-api && npm start
     ```
   * **Terminal 2 (webhook-service):**
     ```powershell
     cd services/webhook-service && npm start
     ```
   * **Terminal 3 (core-service):**
     ```powershell
     cd services/core-service && npm start
     ```

3. **Kiểm tra hoạt động:**
   - Dùng một nick Facebook cá nhân khác, truy cập vào Trang Facebook (Page) của bạn.
   - Để lại bình luận dưới một bài viết bất kỳ (Ví dụ: *"Shop ơi ly này giá bao nhiêu xiền thế"*).
   - Kiểm tra log ở các terminal:
     - `webhook-service` nhận được event webhook và trả về 200 OK.
     - `core-service` nhận được tin nhắn từ Kafka, gọi Gemini AI phân loại ý định thành `PRICING`, soạn câu trả lời gửi vào Kafka `reply_commands`.
     - `backend-api` tiêu thụ command, gọi Facebook Graph API thật để reply bình luận đó.
   - Quay lại trang Facebook, bạn sẽ thấy bình luận của bạn đã được Page tự động trả lời chỉ trong vòng vài giây!
