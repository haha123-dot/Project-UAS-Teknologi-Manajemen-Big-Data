# Kafka Producer dan Consumer – Predictive Maintenance

Project ini merupakan bagian dari implementasi Big Data Analytics untuk pemantauan mesin pabrik dan analisis indikasi downtime.

## Teknologi
- Python
- Apache Kafka
- MongoDB
- kafka-python
- pymongo

## File Program

| File | Fungsi |
|---|---|
| `producer.py` | Membaca data telemetry dari CSV dan mengirimkannya ke Kafka. |
| `consumer.py` | Membaca pesan dari Kafka dan menyimpan atau memperbarui data ke MongoDB. |

## Konfigurasi
- Kafka Topic: `telemetry`
- Database MongoDB: `predictive_maintenance`
- Collection: `telemetry`
- Batas pengiriman: 100.000 pesan
- Consumer Group: `pdm-telemetry-consumer`

## Catatan
Sesuaikan konfigurasi koneksi Kafka, lokasi dataset CSV, dan URI MongoDB sebelum menjalankan program.
