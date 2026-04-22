#!/usr/bin/env python3
import json
import signal
import sys
import threading
import time
import uuid
from typing import Optional

import requests
import gi

gi.require_version("Gst", "1.0")
gi.require_version("GstWebRTC", "1.0")
gi.require_version("GstSdp", "1.0")

from gi.repository import Gst, GLib, GstWebRTC, GstSdp


JANUS_URL = "http://127.0.0.1:8088/janus"
API_SECRET = "local_janus_secret"
ROOM_ID = 1234
ROOM_PIN = "room_join_pin"
DISPLAY_NAME = "usb-camera"
CAMERA_DEVICE = "/dev/video0"


def txid() -> str:
    return uuid.uuid4().hex[:12]


class JanusPublisher:
    def __init__(self) -> None:
        self.http = requests.Session()
        self.session_id = None
        self.handle_id = None
        self.pipeline = None
        self.webrtc = None
        self.mainloop = None
        self.stop_event = threading.Event()

    def post(self, url: str, payload: dict) -> dict:
        payload = dict(payload)
        payload["apisecret"] = API_SECRET
        r = self.http.post(url, json=payload, timeout=20)
        r.raise_for_status()
        return r.json()

    def create_session(self) -> None:
        res = self.post(JANUS_URL, {
            "janus": "create",
            "transaction": txid(),
        })
        self.session_id = res["data"]["id"]
        print(f"[janus] session_id={self.session_id}")

    def attach_videoroom(self) -> None:
        res = self.post(f"{JANUS_URL}/{self.session_id}", {
            "janus": "attach",
            "plugin": "janus.plugin.videoroom",
            "transaction": txid(),
        })
        self.handle_id = res["data"]["id"]
        print(f"[janus] handle_id={self.handle_id}")

    def send_message(self, body: dict, jsep: Optional[dict] = None) -> dict:
        payload = {
            "janus": "message",
            "transaction": txid(),
            "body": body,
        }
        if jsep is not None:
            payload["jsep"] = jsep
        return self.post(f"{JANUS_URL}/{self.session_id}/{self.handle_id}", payload)

    def send_trickle(self, candidate: dict) -> dict:
        return self.post(f"{JANUS_URL}/{self.session_id}/{self.handle_id}", {
            "janus": "trickle",
            "transaction": txid(),
            "candidate": candidate,
        })

    def poll_events_loop(self) -> None:
        poll_url = f"{JANUS_URL}/{self.session_id}?apisecret={API_SECRET}&maxev=1"
        while not self.stop_event.is_set():
            try:
                r = self.http.get(poll_url, timeout=35)
                r.raise_for_status()
                data = r.json()
                events = data if isinstance(data, list) else [data]
                for ev in events:
                    self.handle_event(ev)
            except Exception as e:
                print(f"[janus] poll error: {e}")
                time.sleep(1)

    def handle_event(self, ev: dict) -> None:
        kind = ev.get("janus")

        if kind in ("keepalive", "ack"):
            return

        if kind == "event":
            if "jsep" in ev:
                self.handle_jsep(ev["jsep"])
            pdata = ev.get("plugindata", {}).get("data", {})
            if pdata:
                print("[janus] event:", json.dumps(pdata, ensure_ascii=False))
            return

        print("[janus]", kind, ev)

    def handle_jsep(self, jsep: dict) -> None:
        if jsep.get("type") != "answer":
            print(f"[gst] unexpected JSEP type: {jsep.get('type')}")
            return

        sdp = jsep["sdp"]
        res, sdpmsg = GstSdp.SDPMessage.new()
        if res != GstSdp.SDPResult.OK:
            raise RuntimeError("Failed to allocate SDP")

        parse_res = GstSdp.sdp_message_parse_buffer(
            sdp.encode("utf-8"), sdpmsg
        )
        if parse_res != GstSdp.SDPResult.OK:
            raise RuntimeError(f"Failed to parse SDP answer: {parse_res}")

        answer = GstWebRTC.WebRTCSessionDescription.new(
            GstWebRTC.WebRTCSDPType.ANSWER, sdpmsg
        )

        promise = Gst.Promise.new()
        self.webrtc.emit("set-remote-description", answer, promise)
        promise.interrupt()
        print("[gst] remote answer applied")

    def on_negotiation_needed(self, element) -> None:
        print("[gst] negotiation needed")
        promise = Gst.Promise.new_with_change_func(self.on_offer_created, element, None)
        element.emit("create-offer", None, promise)

    def on_offer_created(self, promise: Gst.Promise, element, _data) -> None:
        promise.wait()
        reply = promise.get_reply()
        offer = reply.get_value("offer")

        set_local = Gst.Promise.new()
        element.emit("set-local-description", offer, set_local)
        set_local.interrupt()

        sdp_text = offer.sdp.as_text()
        print("[gst] local offer created")

        body = {
            "request": "joinandconfigure",
            "ptype": "publisher",
            "room": ROOM_ID,
            "pin": ROOM_PIN,
            "display": DISPLAY_NAME,
            "audio": False,
            "video": True,
        }
        jsep = {
            "type": "offer",
            "sdp": sdp_text,
        }

        res = self.send_message(body, jsep=jsep)
        print("[janus] joinandconfigure response:", json.dumps(res, ensure_ascii=False))
        if "jsep" in res:
            self.handle_jsep(res["jsep"])

    def on_ice_candidate(self, _element, mlineindex: int, candidate: str) -> None:
        try:
            self.send_trickle({
                "candidate": candidate,
                "sdpMLineIndex": int(mlineindex),
            })
            print(f"[gst] sent ICE candidate mline={mlineindex}")
        except Exception as e:
            print(f"[gst] failed to send ICE candidate: {e}")

    def on_ice_gathering_state(self, _element, _pspec) -> None:
        state = self.webrtc.get_property("ice-gathering-state")
        print(f"[gst] ice-gathering-state={state.value_nick}")
        if state == GstWebRTC.WebRTCICEGatheringState.COMPLETE:
            try:
                self.send_trickle({"completed": True})
                print("[gst] sent end-of-candidates")
            except Exception as e:
                print(f"[gst] failed to send end-of-candidates: {e}")

    def on_connection_state(self, _element, _pspec) -> None:
        state = self.webrtc.get_property("connection-state")
        print(f"[gst] connection-state={state.value_nick}")

    def start_pipeline(self) -> None:
        desc = f"""
            v4l2src device={CAMERA_DEVICE} !
            videoconvert !
            queue !
            vp8enc deadline=1 keyframe-max-dist=30 cpu-used=8 threads=2 !
            rtpvp8pay pt=96 picture-id-mode=15-bit name=pay
        """
        self.pipeline = Gst.parse_launch(desc)

        self.webrtc = Gst.ElementFactory.make("webrtcbin", "webrtc")
        if self.webrtc is None:
            raise RuntimeError("Failed to create webrtcbin")

        self.webrtc.set_property("bundle-policy", "max-bundle")
        self.pipeline.add(self.webrtc)

        pay = self.pipeline.get_by_name("pay")
        if pay is None:
            raise RuntimeError("Failed to get payloader")

        ok = pay.link_pads("src", self.webrtc, "sink_%u")
        if not ok:
            raise RuntimeError("Failed to link pay:src to webrtc:sink_%u")

        self.webrtc.connect("on-negotiation-needed", self.on_negotiation_needed)
        self.webrtc.connect("on-ice-candidate", self.on_ice_candidate)
        self.webrtc.connect("notify::ice-gathering-state", self.on_ice_gathering_state)
        self.webrtc.connect("notify::connection-state", self.on_connection_state)

        ret = self.pipeline.set_state(Gst.State.PLAYING)
        if ret == Gst.StateChangeReturn.FAILURE:
            raise RuntimeError("Failed to start pipeline")

        print("[gst] pipeline PLAYING")
    
    def cleanup(self) -> None:
        self.stop_event.set()
        if self.pipeline is not None:
            self.pipeline.set_state(Gst.State.NULL)

        if self.session_id is not None:
            try:
                self.post(f"{JANUS_URL}/{self.session_id}", {
                    "janus": "destroy",
                    "transaction": txid(),
                })
            except Exception:
                pass

    def run(self) -> None:
        self.create_session()
        self.attach_videoroom()

        poll_thread = threading.Thread(target=self.poll_events_loop, daemon=True)
        poll_thread.start()

        self.start_pipeline()

        self.mainloop = GLib.MainLoop()
        self.mainloop.run()


def main() -> int:
    Gst.init(None)
    app = JanusPublisher()

    def stop_handler(_sig, _frame):
        print("\n[main] stopping")
        app.cleanup()
        if app.mainloop is not None:
            app.mainloop.quit()

    signal.signal(signal.SIGINT, stop_handler)
    signal.signal(signal.SIGTERM, stop_handler)

    try:
        app.run()
    except Exception as e:
        print("[main] fatal:", e)
        app.cleanup()
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())