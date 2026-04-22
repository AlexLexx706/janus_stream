import argparse
import asyncio
import json
import secrets
import sys
from typing import Any, Dict, Optional

import aiohttp
from aiortc import RTCPeerConnection, RTCSessionDescription
from aiortc.contrib.media import MediaPlayer


def txn() -> str:
    return secrets.token_hex(12)


class JanusClient:
    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.http: Optional[aiohttp.ClientSession] = None
        self.session_id: Optional[int] = None
        self.handle_id: Optional[int] = None

    async def start(self) -> None:
        self.http = aiohttp.ClientSession()

    async def close(self) -> None:
        if self.http is not None:
            await self.http.close()
            self.http = None

    async def _post(self, url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        assert self.http is not None
        async with self.http.post(url, json=payload) as resp:
            text = await resp.text()
            if resp.status != 200:
                raise RuntimeError(f"HTTP {resp.status}: {text}")
            data = json.loads(text)
            if data.get("janus") == "error":
                raise RuntimeError(f"Janus error: {data}")
            return data

    async def create_session(self) -> int:
        data = await self._post(
            self.base_url,
            {
                "janus": "create",
                "transaction": txn(),
            },
        )
        self.session_id = data["data"]["id"]
        return self.session_id

    async def attach_plugin(self, plugin_name: str = "janus.plugin.videoroom") -> int:
        if self.session_id is None:
            raise RuntimeError("Session is not created")
        data = await self._post(
            f"{self.base_url}/{self.session_id}",
            {
                "janus": "attach",
                "plugin": plugin_name,
                "transaction": txn(),
            },
        )
        self.handle_id = data["data"]["id"]
        return self.handle_id

    async def message(
        self,
        body: Dict[str, Any],
        jsep: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        if self.session_id is None or self.handle_id is None:
            raise RuntimeError("Session/handle is not ready")

        payload: Dict[str, Any] = {
            "janus": "message",
            "body": body,
            "transaction": txn(),
        }
        if jsep is not None:
            payload["jsep"] = jsep

        return await self._post(
            f"{self.base_url}/{self.session_id}/{self.handle_id}",
            payload,
        )

    async def trickle(self, candidate: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        if self.session_id is None or self.handle_id is None:
            raise RuntimeError("Session/handle is not ready")

        payload: Dict[str, Any] = {
            "janus": "trickle",
            "transaction": txn(),
        }

        if candidate is None:
            payload["candidate"] = {"completed": True}
        else:
            payload["candidate"] = candidate

        return await self._post(
            f"{self.base_url}/{self.session_id}/{self.handle_id}",
            payload,
        )

    async def keepalive(self) -> Dict[str, Any]:
        if self.session_id is None:
            raise RuntimeError("Session is not ready")

        return await self._post(
            f"{self.base_url}/{self.session_id}",
            {
                "janus": "keepalive",
                "transaction": txn(),
            },
        )

    async def long_poll(self) -> Dict[str, Any]:
        if self.session_id is None:
            raise RuntimeError("Session is not ready")
        assert self.http is not None

        url = f"{self.base_url}/{self.session_id}?maxev=1&rid={secrets.randbits(32)}"
        async with self.http.get(url, timeout=aiohttp.ClientTimeout(total=60)) as resp:
            text = await resp.text()
            if resp.status != 200:
                raise RuntimeError(f"Long poll HTTP {resp.status}: {text}")
            return json.loads(text)


async def wait_for_janus_event(
    janus: JanusClient,
    *,
    want_jsep: bool = False,
    timeout_s: float = 30.0,
) -> Dict[str, Any]:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s

    while True:
        remain = deadline - loop.time()
        if remain <= 0:
            raise TimeoutError("Timeout waiting Janus event")

        msg = await asyncio.wait_for(janus.long_poll(), timeout=remain)

        janus_type = msg.get("janus")
        if janus_type in ("keepalive", "ack"):
            continue

        if janus_type == "event":
            if want_jsep and "jsep" in msg:
                return msg
            if not want_jsep:
                return msg

        print("[janus event]", json.dumps(msg, indent=2), file=sys.stderr)


async def keepalive_loop(janus: JanusClient) -> None:
    while True:
        await asyncio.sleep(20)
        resp = await janus.keepalive()
        print("[janus] keepalive:", json.dumps(resp, indent=2))


async def event_loop(janus: JanusClient) -> None:
    while True:
        msg = await janus.long_poll()
        print("[janus event bg]", json.dumps(msg, indent=2))


async def run(args: argparse.Namespace) -> None:
    janus = JanusClient(args.janus)
    pc = RTCPeerConnection()
    player: Optional[MediaPlayer] = None

    @pc.on("icecandidate")
    async def on_icecandidate(candidate) -> None:
        if candidate is None:
            await janus.trickle(None)
            return

        cand = {
            "candidate": candidate.to_sdp(),
            "sdpMid": candidate.sdpMid,
            "sdpMLineIndex": candidate.sdpMLineIndex,
        }
        await janus.trickle(cand)

    @pc.on("connectionstatechange")
    async def on_connectionstatechange() -> None:
        print(f"[pc] connectionState={pc.connectionState}")
        if pc.connectionState == "failed":
            await pc.close()

    await janus.start()
    keepalive_task: Optional[asyncio.Task] = None
    events_task: Optional[asyncio.Task] = None

    try:
        session_id = await janus.create_session()
        print(f"[janus] session_id={session_id}")

        handle_id = await janus.attach_plugin("janus.plugin.videoroom")
        print(f"[janus] handle_id={handle_id}")

        join_resp = await janus.message(
            {
                "request": "join",
                "ptype": "publisher",
                "room": args.room,
                "display": args.display,
            }
        )
        print("[janus] join ack:", json.dumps(join_resp, indent=2))

        joined_event = await wait_for_janus_event(janus, want_jsep=False, timeout_s=15)
        print("[janus] joined:", json.dumps(joined_event, indent=2))

        player = MediaPlayer(
            args.device,
            format="v4l2",
            options={
                "video_size": args.video_size,
                "framerate": str(args.framerate),
            },
        )

        if player.video is None:
            raise RuntimeError("No video track from camera")

        pc.addTrack(player.video)

        offer = await pc.createOffer()
        await pc.setLocalDescription(offer)

        publish_resp = await janus.message(
            body={
                "request": "publish",
                "audio": False,
                "video": True,
                "videocodec": args.videocodec,
                "bitrate": args.bitrate,
            },
            jsep={
                "type": pc.localDescription.type,
                "sdp": pc.localDescription.sdp,
                "trickle": True,
            },
        )
        print("[janus] publish ack:", json.dumps(publish_resp, indent=2))

        configured_event = await wait_for_janus_event(janus, want_jsep=True, timeout_s=30)
        print("[janus] configured:", json.dumps(configured_event, indent=2))

        jsep = configured_event["jsep"]
        answer = RTCSessionDescription(sdp=jsep["sdp"], type=jsep["type"])
        await pc.setRemoteDescription(answer)

        print("\nPublishing started. Press Ctrl+C to stop.\n")

        keepalive_task = asyncio.create_task(keepalive_loop(janus))
        events_task = asyncio.create_task(event_loop(janus))

        while True:
            await asyncio.sleep(1)

    finally:
        for task in (keepalive_task, events_task):
            if task is not None:
                task.cancel()
        await asyncio.gather(
            *(task for task in (keepalive_task, events_task) if task is not None),
            return_exceptions=True,
        )
        await pc.close()
        if player is not None:
            player.stop()
        await janus.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--janus", required=True, help="Например: http://127.0.0.1:8088/janus")
    parser.add_argument("--room", type=int, required=True, help="ID комнаты VideoRoom")
    parser.add_argument("--display", default="python-camera")
    parser.add_argument("--device", default="/dev/video0")
    parser.add_argument("--video-size", dest="video_size", default="640x480")
    parser.add_argument("--framerate", type=int, default=30)
    parser.add_argument("--videocodec", default="vp8", choices=["vp8", "h264"])
    parser.add_argument("--bitrate", type=int, default=512_000)
    args = parser.parse_args()

    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()