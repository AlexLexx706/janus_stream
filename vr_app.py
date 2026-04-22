from flask import Flask, render_template

app = Flask(__name__)

# Подставь адрес своего Janus.
# Если Flask и Janus на одном сервере, можно оставить localhost для backend,
# но в браузере нужен адрес, доступный клиенту.
JANUS_WS_URL = "ws://10.57.149.174:8188/"
ROOM_ID = 1234
DISPLAY_NAME = "web-viewer"

@app.route("/")
def index():
    return render_template(
        "index.html",
        janus_ws_url=JANUS_WS_URL,
        room_id=ROOM_ID,
        display_name=DISPLAY_NAME,
    )

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)