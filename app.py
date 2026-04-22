from flask import Flask, render_template
IP = "10.57.149.174"

app = Flask(__name__)

@app.route("/")
def index():
    return render_template(
        "index.html",
        janus_url=f"http://{IP}:8088/janus",  # адрес вашего Janus
        stream_id=100,                               # id mountpoint в Streaming plugin
    )

if __name__ == "__main__":
    # Для локального теста достаточно встроенного сервера Flask
    app.run(host="0.0.0.0", port=5000, debug=True)
