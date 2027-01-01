FROM python:3.12-slim
ENV TOKENIZERS_PARALLELISM=false MODEL_DIR=/models ENCODER_HOST=0.0.0.0
RUN pip install --no-cache-dir numpy==2.6.0 tokenizers==0.22.2 onnxruntime==1.32.0
COPY encoder.py /encoder.py
RUN python /encoder.py --download
USER 10001:10001
CMD ["python","/encoder.py"]
