# Gunakan base image Python yang ringan
FROM python:3.11-slim

# Tetapkan direktori kerja di dalam container
WORKDIR /app

# Buat user non-root untuk keamanan
# RUN adduser --system --group appuser
# Opsi alternatif yang lebih kompatibel/sederhana (tanpa grup terpisah):
RUN adduser --disabled-password --gecos '' appuser

# Salin file dependensi terlebih dahulu untuk memanfaatkan caching Docker
COPY requirements.txt ./

# Install dependensi
# --no-cache-dir: Mengurangi ukuran image
# --user: Install sebagai user biasa, tapi kita perlu root untuk install awal
# Kita akan install sebagai root dulu, lalu ganti user
RUN pip install --no-cache-dir -r requirements.txt

# Ganti kepemilikan direktori kerja ke user baru (Opsional tapi bagus)
# Jika user appuser dibuat dengan grupnya sendiri:
# RUN chown -R appuser:appuser /app
# Jika user appuser dibuat tanpa grup terpisah (seperti di atas):
RUN chown -R appuser /app

# Ganti ke user non-root
USER appuser

# Salin kode aplikasi
COPY ./src ./src

# Ekspos port yang digunakan aplikasi (sesuai port Uvicorn)
EXPOSE 8080

# Perintah default untuk menjalankan aplikasi saat container start
CMD ["python", "-m", "uvicorn", "src.main:app", "--host", "0.0.0.0", "--port", "8080"]
