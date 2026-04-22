import asyncio
import json
import logging
import signal
import time
import uuid
from typing import Any, Dict, List, Optional, Union

import aiohttp
import cv2
from av import VideoFrame
from aiortc import (
    RTCConfiguration,
    RTCIceServer,
    RTCPeerConnection,
    RTCSessionDescription,
    VideoStreamTrack,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s:%(name)s:%(message)s",
)
logger = logging.getLogger("janus_webrtc_publisher")


class JanusError(Exception):
    pass


class JanusRestClient:
    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")
        self.http: Optional[aiohttp.ClientSession] = None
        self.session_id: Optional[int] = None
        self.handle_id: Optional[int] = None

    async def __aenter__(self):
        timeout = aiohttp.ClientTimeout(total=40)
        self.http = aiohttp.ClientSession(timeout=timeout)
        return self

    async def __aexit__(self, exc_type, exc, tb):
        try:
            await self.destroy()
        finally:
            if self.http:
                await self.http.close()

    async def _post(self, url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        assert self.http is not None
        async with self.http.post(url, json=payload) as resp:
            text = await resp.text()
            if resp.status != 200:
                raise JanusError(f"HTTP {resp.status}: {text}")
            data = json.loads(text)
            if data.get("janus") == "error":
                err = data.get("error", {})
                raise JanusError(f"Janus error: {err}")
            return data

    async def create(self) -> int:
        payload = {
            "janus": "create",
            "transaction": uuid.uuid4().hex,
        }
        data = await self._post(self.base_url, payload)
        self.session_id = data["data"]["id"]
        logger.info("Janus session created: %s", self.session_id)
        return self.session_id

    async def attach(self, plugin: str) -> int:
        if self.session_id is None:
            raise JanusError("Session not created")
        payload = {
            "janus": "attach",
            "plugin": plugin,
            "transaction": uuid.uuid4().hex,
        }
        url = f"{self.base_url}/{self.session_id}"
        data = await self._post(url, payload)
        self.handle_id = data["data"]["id"]
        logger.info("Attached handle: %s", self.handle_id)
        return self.handle_id

    async def message(
        self,
        body: Dict[str, Any],
        jsep: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        if self.session_id is None or self.handle_id is None:
            raise JanusError("Session/handle not ready")

        payload: Dict[str, Any] = {
            "janus": "message",
            "body": body,
            "transaction": uuid.uuid4().hex,
        }
        if jsep is not None:
            payload["jsep"] = jsep

        url = f"{self.base_url}/{self.session_id}/{self.handle_id}"
        return await self._post(url, payload)

    async def trickle(self, candidate: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        if self.session_id is None or self.handle_id is None:
            raise JanusError("Session/handle not ready")

        payload: Dict[str, Any] = {
            "janus": "trickle",
            "transaction": uuid.uuid4().hex,
        }
        if candidate is None:
            payload["candidate"] = {"completed": True}
        else:
            payload["candidate"] = candidate

        url = f"{self.base_url}/{self.session_id}/{self.handle_id}"
        return await self._post(url, payload)

    async def keepalive(self) -> Dict[str, Any]:
        if self.session_id is None:
            raise JanusError("Session not ready")

        payload = {
            "janus": "keepalive",
            "transaction": uuid.uuid4().hex,
        }
        url = f"{self.base_url}/{self.session_id}"
        return await self._post(url, payload)

    async def poll(self, maxev: int = 1) -> Union[Dict[str, Any], List[Dict[str, Any]]]:
        if self.session_id is None:
            raise JanusError("Session not ready")
        assert self.http is not None

        rid = int(time.time() * 1000)
        url = f"{self.base_url}/{self.session_id}?maxev={maxev}&rid={rid}"

        async with self.http.get(url) as resp:
            text = await resp.text()
            if resp.status != 200:
                raise JanusError(f"Poll failed: HTTP {resp.status}: {text}")
            return json.loads(text)

    async def detach(self):
        if self.session_id is None or self.handle_id is None:
            return

        payload = {
            "janus": "detach",
            "transaction": uuid.uuid4().hex,
        }
        url = f"{self.base_url}/{self.session_id}/{self.handle_id}"
        try:
            await self._post(url, payload)
            logger.info("Detached handle: %s", self.handle_id)
        except Exception as e:
            logger.warning("Detach failed: %s", e)
        self.handle_id = None

    async def destroy(self):
        await self.detach()
        if self.session_id is None:
            return

        payload = {
            "janus": "destroy",
            "transaction": uuid.uuid4().hex,
        }
        url = f"{self.base_url}/{self.session_id}"
        try:
            await self._post(url, payload)
            logger.info("Destroyed Janus session: %s", self.session_id)
        except Exception as e:
            logger.warning("Destroy failed: %s", e)
        self.session_id = None


class CameraVideoTrack(VideoStreamTrack):
    """
    Читает кадры из OpenCV и публикует их как WebRTC video track.
    """

    def __init__(self, device_index: int = 0, width: int = 1280, height: int = 720, fps: int = 30):
        super().__init__()
        self.cap = cv2.VideoCapture(device_index)
        if not self.cap.isOpened():
            raise RuntimeError(f"Cannot open camera {device_index}")

        self.cap.set(cv2.CAP_PROP_FRAME_WIDTH, width)
        self.cap.set(cv2.CAP_PROP_FRAME_HEIGHT, height)
        self.cap.set(cv2.CAP_PROP_FPS, fps)
        self._closed = False

    async def recv(self) -> VideoFrame:
        pts, time_base = await self.next_timestamp()

        ok, frame = self.cap.read()
        if not ok:
            raise RuntimeError("Failed to read frame from camera")

        frame = cv2.cvtColor(frame, cv2.COLOR_BGR2RGB)

        video_frame = VideoFrame.from_ndarray(frame, format="rgb24")
        video_frame.pts = pts
        video_frame.time_base = time_base
        return video_frame

    def close(self):
        if not self._closed:
            self._closed = True
            if self.cap:
                self.cap.release()


async def wait_for_janus_event(
    janus: JanusRestClient,
    expected_janus: Optional[str] = None,
    expected_videoroom: Optional[str] = None,
) -> Dict[str, Any]:
    while True:
        raw = await janus.poll(maxev=1)
        events = raw if isinstance(raw, list) else [raw]

        for event in events:
            janus_type = event.get("janus")
            plugindata = event.get("plugindata", {})
            data = plugindata.get("data", {})

            logger.info("Event from Janus: %s", event)

            if janus_type == "keepalive":
                continue

            if expected_janus and janus_type != expected_janus:
                continue

            if expected_videoroom and data.get("videoroom") != expected_videoroom:
                continue

            return event


async def janus_poll_loop(janus: JanusRestClient, stop_event: asyncio.Event) -> None:
    while not stop_event.is_set():
        try:
            raw = await janus.poll(maxev=5)
            events = raw if isinstance(raw, list) else [raw]

            for event in events:
                logger.info("Async Janus event: %s", event)
                janus_type = event.get("janus")

                if janus_type == "keepalive":
                    continue

                if janus_type == "timeout":
                    logger.warning("Janus session timeout event received")
                    stop_event.set()
                    return

                if janus_type == "hangup":
                    logger.warning("Janus hangup event received: %s", event)
                    stop_event.set()
                    return

                if janus_type == "detached":
                    logger.warning("Janus detached event received: %s", event)
                    stop_event.set()
                    return

                if janus_type == "error":
                    logger.warning("Janus error event received: %s", event)
                    stop_event.set()
                    return

        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.exception("Poll loop failed: %s", e)
            await asyncio.sleep(1)


async def janus_keepalive_loop(janus: JanusRestClient, stop_event: asyncio.Event) -> None:
    while not stop_event.is_set():
        try:
            await asyncio.sleep(25)
            if stop_event.is_set():
                return
            response = await janus.keepalive()
            logger.info("Janus keepalive response: %s", response)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.exception("Keepalive loop failed: %s", e)
            stop_event.set()
            return


async def run_publisher():
    JANUS_URL = "http://localhost:8088/janus"
    ROOM_ID = 1234
    DISPLAY_NAME = "python-camera"
    CAMERA_INDEX = 0

    janus = JanusRestClient(JANUS_URL)

    ice_servers = [
        RTCIceServer(urls=["stun:stun.l.google.com:19302"]),
    ]
    pc = RTCPeerConnection(configuration=RTCConfiguration(iceServers=ice_servers))

    stop_event = asyncio.Event()
    video_track: Optional[CameraVideoTrack] = None
    poll_task: Optional[asyncio.Task] = None
    keepalive_task: Optional[asyncio.Task] = None

    @pc.on("iceconnectionstatechange")
    async def on_iceconnectionstatechange():
        logger.info("ICE connection state: %s", pc.iceConnectionState)
        if pc.iceConnectionState in ("failed", "closed", "disconnected"):
            stop_event.set()

    @pc.on("connectionstatechange")
    async def on_connectionstatechange():
        logger.info("Peer connection state: %s", pc.connectionState)
        if pc.connectionState in ("failed", "closed", "disconnected"):
            stop_event.set()

    @pc.on("icecandidate")
    async def on_icecandidate(candidate):
        try:
            if candidate is None:
                await janus.trickle(None)
                return

            payload = {
                "candidate": candidate.to_sdp(),
                "sdpMid": candidate.sdpMid,
                "sdpMLineIndex": candidate.sdpMLineIndex,
            }
            await janus.trickle(payload)
        except Exception as e:
            logger.exception("Failed to send ICE candidate: %s", e)
            stop_event.set()

    try:
        async with janus:
            await janus.create()
            await janus.attach("janus.plugin.videoroom")

            join_body = {
                "request": "join",
                "ptype": "publisher",
                "room": ROOM_ID,
                "display": DISPLAY_NAME,
            }
            await janus.message(join_body)

            joined_event = await wait_for_janus_event(
                janus,
                expected_janus="event",
                expected_videoroom="joined",
            )
            logger.info("Joined room: %s", joined_event)

            video_track = CameraVideoTrack(
                device_index=CAMERA_INDEX,
                width=1280,
                height=720,
                fps=30,
            )
            pc.addTrack(video_track)

            offer = await pc.createOffer()
            await pc.setLocalDescription(offer)

            publish_body = {
                "request": "publish",
                "audio": False,
                "video": True,
                "videocodec": "h264",
                "bitrate": 1500000,
                "display": DISPLAY_NAME,
            }
            publish_jsep = {
                "type": pc.localDescription.type,
                "sdp": pc.localDescription.sdp,
            }

            await janus.message(publish_body, jsep=publish_jsep)

            publish_event = await wait_for_janus_event(
                janus,
                expected_janus="event",
                expected_videoroom="event",
            )

            if "jsep" not in publish_event:
                raise JanusError(f"No JSEP answer in publish response: {publish_event}")

            answer = publish_event["jsep"]
            await pc.setRemoteDescription(
                RTCSessionDescription(sdp=answer["sdp"], type=answer["type"])
            )

            logger.info("WebRTC publishing established")

            poll_task = asyncio.create_task(janus_poll_loop(janus, stop_event))
            keepalive_task = asyncio.create_task(janus_keepalive_loop(janus, stop_event))

            await stop_event.wait()
            logger.info("Stop event received, shutting down publisher")

    finally:
        for task in (poll_task, keepalive_task):
            if task is not None:
                task.cancel()
        if poll_task is not None or keepalive_task is not None:
            await asyncio.gather(
                *(t for t in (poll_task, keepalive_task) if t is not None),
                return_exceptions=True,
            )

        if video_track is not None:
            video_track.close()

        await pc.close()
        logger.info("PeerConnection closed")


def main():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    stop_called = False
    main_task: Optional[asyncio.Task] = None

    def _stop():
        nonlocal stop_called, main_task
        if stop_called:
            return
        stop_called = True
        if main_task is not None:
            main_task.cancel()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _stop)
        except NotImplementedError:
            pass

    try:
        main_task = loop.create_task(run_publisher())
        loop.run_until_complete(main_task)
    except asyncio.CancelledError:
        pass
    except KeyboardInterrupt:
        pass
    finally:
        pending = [t for t in asyncio.all_tasks(loop) if not t.done()]
        for task in pending:
            task.cancel()
        if pending:
            loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
        loop.close()


if __name__ == "__main__":
    main()