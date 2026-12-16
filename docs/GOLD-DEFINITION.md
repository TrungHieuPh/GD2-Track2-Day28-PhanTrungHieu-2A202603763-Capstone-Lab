# Định nghĩa chỉ số tầng Gold

Để đảm bảo nhất quán tuyệt đối giữa tầng Gold (`gold/account_facts`, `gold/region_summary`), bảng phục vụ `serving.account_features`, công cụ `query_gold` và câu trả lời của trợ lý AI, hệ thống áp dụng định nghĩa sau:

- **`confirmed_orders_count`**: số lượng đơn hàng trong `silver/orders` có `status IN ('confirmed', 'paid')`.
- **`confirmed_total_vnd`**: tổng `amount_vnd` của các đơn hàng trong `silver/orders` có `status IN ('confirmed', 'paid')` (không tính đơn ở trạng thái `draft`).
- **`open_credit_requests_count`**: số lượng yêu cầu hạn mức trong `silver/credit_requests` có `status = 'submitted'`.
- **`gold_version`**: số phiên bản Delta Lake của bảng `gold/account_facts` đã được công bố thành công qua bước `publish` và ghi trong `manifests/latest.json`.
