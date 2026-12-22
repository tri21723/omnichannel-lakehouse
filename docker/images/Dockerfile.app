FROM omnichannel/return-risk:ml-v1
COPY ml /app/ml
COPY spark/lib/trino_http.py /app/spark/lib/
COPY app /app/app
ADD --checksum=sha256:2812cb8825fdc57469eb2f7bb055e9429244e599920511ee477e828499b632cb https://cdn.jsdelivr.net/npm/chart.js@4.4.7/dist/chart.umd.js /app/app/static/chart.js
RUN chmod 644 /app/app/static/chart.js
USER 65534
CMD ["python","-m","uvicorn","app.main:app","--host","0.0.0.0","--port","8086","--no-access-log"]
