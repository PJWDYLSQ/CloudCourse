from flask import Flask
import redis

app = Flask(__name__)

# 读取环境变量获取 Redis 配置
import os
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
REDIS_PWD = os.getenv("REDIS_PASSWORD", "")

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, password=REDIS_PWD, decode_responses=True)

@app.route("/api/ping")
def ping():
    print("收到前端请求 /api/ping")
    return '{"status":"ok"}'

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
