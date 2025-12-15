FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY  . .
ENV PYTHONUNBUFFERED=1
CMD ["streamlit", "run", "view.py", "--server.port=8503", "--server.address=0.0.0.0"]  

