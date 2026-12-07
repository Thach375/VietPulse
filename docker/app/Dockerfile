# Một image cho cả API và dashboard; lệnh chạy chọn thành phần.
FROM python:3.11-slim-bookworm
WORKDIR /opt/vietpulse
COPY pyproject.toml ./
COPY common/ common/
COPY crawlers/ crawlers/
COPY jobs/ jobs/
COPY api/ api/
COPY dashboards/ dashboards/
COPY .streamlit/ .streamlit/
# reference/ (tên chủ đề, thực thể) có thể chưa có; pyproject.toml giữ cho COPY luôn khớp ít nhất một file.
COPY pyproject.toml reference* reference/
RUN pip install --no-cache-dir '.[api,dashboard]' \
 && useradd --uid 1000 --create-home app \
 && python3 -c 'import api.main, dashboards.charts'
USER 1000:1000
EXPOSE 8000 8501
CMD ["python3", "-m", "uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
