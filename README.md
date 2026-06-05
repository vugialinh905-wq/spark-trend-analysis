# Spark Trend Analysis — Task 1: Data Ingestion

## Mô tả
Task 1 của pipeline phân tích xu hướng bán hàng (Trend Analysis)
sử dụng Apache Spark với dataset Online Retail thực tế từ Kaggle.

## Dataset
- **Nguồn:** UCI Machine Learning Repository / Kaggle
- **Link:** https://www.kaggle.com/datasets/vijayuv/onlineretail
- **Kích thước:** 541,909 records
- **Thời gian:** 12/2010 – 12/2011
- **Các cột:** InvoiceNo, StockCode, Description, Quantity, InvoiceDate, UnitPrice, CustomerID, Country

## Yêu cầu cài đặt
- Python 3.x
- Java 11
- Apache Spark 3.5.1
- PySpark 3.5.1

## Cài đặt môi trường
```bash
# Cài PySpark
pip3 install pyspark==3.5.1

# Kiểm tra
python3 -c "import pyspark; print(pyspark.__version__)"
```

## Cách chạy
```bash
# Clone repo
git clone https://github.com/vugialinh905-wq/spark-trend-analysis.git
cd spark-trend-analysis

# Chạy Task 1
python3 task1_ingestion.py
```

## Kết quả Task 1
| Bước | Kết quả |
|------|---------|
| Records gốc | 541,909 |
| Records sau làm sạch | 397,884 |
| Records đã xóa | 144,025 |
| Top country | United Kingdom (354,321) |
| Max Revenue | 168,469.6 |

## Những gì Task 1 làm
1. Load dataset OnlineRetail.csv vào Spark
2. Kiểm tra schema và dữ liệu mẫu
3. Phát hiện và xử lý giá trị null
4. Lọc bỏ Quantity ≤ 0 và đơn hoàn trả
5. Thêm cột Revenue = Quantity × UnitPrice
6. Thống kê tổng quan
7. Lưu cleaned data để dùng cho Task 2
