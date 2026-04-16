import tkinter as tk
from tkinter import ttk
import threading
import time
import requests
import json
import uuid
import queue
from http.server import HTTPServer, BaseHTTPRequestHandler
import paho.mqtt.client as mqtt
from matplotlib.figure import Figure
from matplotlib.backends.backend_tkagg import FigureCanvasTkAgg

HTTP_PORT = 8081
MQTT_BROKER = "127.0.0.1"
MQTT_PORT = 1883
TOPIC = "simulation/data"


class ReqResHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        start_time = time.time()
        content_length = int(self.headers["Content-Length"])
        post_data = self.rfile.read(content_length)
        data = json.loads(post_data.decode())

        delay = self.server.processing_delay
        time.sleep(delay)

        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()

        response = {
            "status": "ACK",
            "id": data.get("id"),
            "server_process_time": time.time() - start_time,
        }
        self.wfile.write(json.dumps(response).encode())

    def log_message(self, format, *args):
        pass


class App(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("Simulasi Model Komunikasi")
        self.geometry("1100x800")

        self.server_delay = 0.5
        self.ps_delay = 0.5

        self.ui_queue = queue.Queue()

        self.rr_latency = []
        self.ps_latency = []
        self.rr_timestamps = []
        self.ps_timestamps = []

        self.ps_subs = [
            tk.BooleanVar(value=True),
            tk.BooleanVar(value=True),
            tk.BooleanVar(value=True),
        ]

        self._setup_ui()
        self._start_servers()
        self._start_mqtt()

        self.after(100, self.process_ui_queue)
        self.after(1000, self.update_charts)

    def _setup_ui(self):
        main_paned = ttk.PanedWindow(self, orient=tk.VERTICAL)
        main_paned.pack(fill=tk.BOTH, expand=True)

        top_frame = ttk.Frame(main_paned)
        main_paned.add(top_frame, weight=3)

        bottom_frame = ttk.Frame(main_paned)
        main_paned.add(bottom_frame, weight=2)

        rr_frame = ttk.LabelFrame(top_frame, text="Request-Response (HTTP)")
        rr_frame.pack(side=tk.LEFT, fill=tk.BOTH, expand=True, padx=5, pady=5)

        rr_ctrl = ttk.Frame(rr_frame)
        rr_ctrl.pack(fill=tk.X, padx=5, pady=5)
        ttk.Label(rr_ctrl, text="Latency Server (dtk):").grid(row=0, column=0)
        self.rr_delay_scale = ttk.Scale(
            rr_ctrl,
            from_=0.0,
            to=2.0,
            value=self.server_delay,
            command=self.update_rr_delay,
        )
        self.rr_delay_scale.grid(row=0, column=1, sticky="we", padx=5)
        self.rr_delay_lbl = ttk.Label(rr_ctrl, text=f"{self.server_delay:.2f}s")
        self.rr_delay_lbl.grid(row=0, column=2)

        ttk.Button(rr_ctrl, text="Kirim 1 Request", command=self.send_rr_single).grid(
            row=1, column=0, columnspan=3, pady=2
        )
        self.rr_spam_btn = ttk.Button(
            rr_ctrl, text="Spam Request", command=self.toggle_rr_spam
        )
        self.rr_spam_btn.grid(row=2, column=0, columnspan=3, pady=2)

        self.rr_cvs = tk.Canvas(rr_frame, bg="white", height=200)
        self.rr_cvs.pack(fill=tk.BOTH, expand=True, pady=5)

        self.rr_cvs.create_line(100, 100, 400, 100, width=2, fill="gray")

        self.rr_user_oval = self.rr_cvs.create_oval(70, 70, 130, 130, fill="lightblue")
        self.rr_cvs.create_text(100, 100, text="User")

        self.rr_server_rect = self.rr_cvs.create_rectangle(
            370, 70, 430, 130, fill="lightgreen"
        )
        self.rr_cvs.create_text(400, 100, text="Server")

        ps_frame = ttk.LabelFrame(top_frame, text="Publish-Subscribe (MQTT)")
        ps_frame.pack(side=tk.RIGHT, fill=tk.BOTH, expand=True, padx=5, pady=5)

        ps_ctrl = ttk.Frame(ps_frame)
        ps_ctrl.pack(fill=tk.X, padx=5, pady=5)

        ttk.Label(ps_ctrl, text="Interval Publish (dtk):").grid(row=0, column=0)
        self.ps_delay_scale = ttk.Scale(
            ps_ctrl,
            from_=0.05,
            to=1.0,
            value=self.ps_delay,
            command=self.update_ps_delay,
        )
        self.ps_delay_scale.grid(row=0, column=1, sticky="we", padx=5)
        self.ps_delay_lbl = ttk.Label(ps_ctrl, text=f"{self.ps_delay:.2f}s")
        self.ps_delay_lbl.grid(row=0, column=2)

        ttk.Button(ps_ctrl, text="Publish 1 Pesan", command=self.send_ps_single).grid(
            row=1, column=0, pady=2
        )
        self.ps_spam_btn = ttk.Button(
            ps_ctrl, text="Publish Terus", command=self.toggle_ps_spam
        )
        self.ps_spam_btn.grid(row=1, column=1, pady=2)

        sub_ctrl = ttk.Frame(ps_frame)
        sub_ctrl.pack(fill=tk.X)
        ttk.Checkbutton(
            sub_ctrl,
            text="Sub 1",
            variable=self.ps_subs[0],
            command=self.redraw_ps_lines,
        ).pack(side=tk.LEFT)
        ttk.Checkbutton(
            sub_ctrl,
            text="Sub 2",
            variable=self.ps_subs[1],
            command=self.redraw_ps_lines,
        ).pack(side=tk.LEFT)
        ttk.Checkbutton(
            sub_ctrl,
            text="Sub 3",
            variable=self.ps_subs[2],
            command=self.redraw_ps_lines,
        ).pack(side=tk.LEFT)

        self.ps_cvs = tk.Canvas(ps_frame, bg="white", height=260)
        self.ps_cvs.pack(fill=tk.BOTH, expand=True, pady=5)

        self.pub_idx = self.ps_cvs.create_oval(230, 10, 270, 50, fill="lightblue")
        self.ps_cvs.create_text(250, 60, text="Publisher")

        self.ps_cvs.create_line(250, 60, 250, 90, fill="gray", dash=(4, 4), width=1)
        
        self.broker_idx = self.ps_cvs.create_rectangle(220, 90, 280, 130, fill="orange")
        self.ps_cvs.create_text(250, 110, text="Broker")

        self.sub_coords = [(100, 210), (250, 210), (400, 210)]
        self.ps_lines = []
        for i, (cx, cy) in enumerate(self.sub_coords):
            self.ps_cvs.create_oval(
                cx - 20, cy - 20, cx + 20, cy + 20, fill="lightblue"
            )
            self.ps_cvs.create_text(cx, cy, text=f"Sub {i + 1}")

        self.redraw_ps_lines()

        self.fig = Figure(figsize=(10, 3), dpi=100)
        self.ax1 = self.fig.add_subplot(121)
        self.ax2 = self.fig.add_subplot(122)

        self.canvas_widget = FigureCanvasTkAgg(self.fig, master=bottom_frame)
        self.canvas_widget.get_tk_widget().pack(fill=tk.BOTH, expand=True)

        self.is_rr_spamming = False
        self.is_ps_spamming = False

    def redraw_ps_lines(self):
        for line in self.ps_lines:
            self.ps_cvs.delete(line)
        self.ps_lines = []

        bx, by = 250, 130
        for i, (cx, cy) in enumerate(self.sub_coords):
            is_sub = self.ps_subs[i].get()
            color = "gray" if is_sub else "pink"
            dash = () if is_sub else (4, 4)
            width = 2 if is_sub else 1
            line = self.ps_cvs.create_line(
                bx, by, cx, cy - 20, fill=color, dash=dash, width=width
            )
            self.ps_lines.append(line)

    def draw_anim_dot(
        self, canvas, x1, y1, x2, y2, color, duration=0.2, on_complete=None
    ):
        dot = canvas.create_oval(
            x1 - 6, y1 - 6, x1 + 6, y1 + 6, fill=color, outline="black"
        )
        steps = 15
        dt = int((duration * 1000) / steps)
        dx = (x2 - x1) / steps
        dy = (y2 - y1) / steps

        def move(step=0):
            if step < steps:
                canvas.move(dot, dx, dy)
                self.after(dt, lambda: move(step + 1))
            else:
                canvas.delete(dot)
                if on_complete:
                    on_complete()

        move()

    def process_ui_queue(self):
        try:
            while True:
                msg = self.ui_queue.get_nowait()
                msg_type = msg[0]
                if msg_type == "update_chart":
                    self.rr_latency.append(msg[1])
                    self.rr_timestamps.append(msg[2])
                    if len(self.rr_latency) > 100:
                        self.rr_latency.pop(0)
                        self.rr_timestamps.pop(0)
                elif msg_type == "rr_anim_res":
                    self.draw_anim_dot(self.rr_cvs, 370, 100, 130, 100, "green", 0.1)
                elif msg_type == "ps_anim_pub":
                    self.ps_cvs.itemconfig(self.pub_idx, fill="yellow")
                    self.after(100, lambda: self.ps_cvs.itemconfig(self.pub_idx, fill="lightblue"))
                    
                    def on_reached_broker():
                        self.ps_cvs.itemconfig(self.broker_idx, fill="yellow")
                        self.after(
                            100,
                            lambda: self.ps_cvs.itemconfig(self.broker_idx, fill="orange"),
                        )
                        bx, by = 250, 130
                        for i, (cx, cy) in enumerate(self.sub_coords):
                            if self.ps_subs[i].get():
                                self.draw_anim_dot(
                                    self.ps_cvs, bx, by, cx, cy - 20, "red", 0.3
                                )
                                
                    self.draw_anim_dot(self.ps_cvs, 250, 60, 250, 90, "black", 0.2, on_complete=on_reached_broker)

        except queue.Empty:
            pass
        self.after(100, self.process_ui_queue)

    def _start_servers(self):
        self.httpd = HTTPServer(("0.0.0.0", HTTP_PORT), ReqResHandler)
        self.httpd.processing_delay = self.server_delay
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def _start_mqtt(self):
        self.mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self.mqtt_client.on_message = self.on_mqtt_message
        try:
            self.mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
            self.mqtt_client.subscribe(TOPIC)
            self.mqtt_client.loop_start()
        except Exception as e:
            print("MQTT Error:", e)

    def on_mqtt_message(self, client, userdata, msg):
        now = time.time()
        payload = json.loads(msg.payload.decode())
        sent_time = payload.get("timestamp", now)
        latency = (now - sent_time) * 1000

        self.ps_latency.append(latency)
        self.ps_timestamps.append(now)

        if len(self.ps_latency) > 100:
            self.ps_latency.pop(0)
            self.ps_timestamps.pop(0)

        self.ui_queue.put(("ps_anim_pub",))

    def update_rr_delay(self, val):
        self.server_delay = float(val)
        self.httpd.processing_delay = self.server_delay
        self.rr_delay_lbl.config(text=f"{self.server_delay:.2f}s")

    def update_ps_delay(self, val):
        self.ps_delay = float(val)
        self.ps_delay_lbl.config(text=f"{self.ps_delay:.2f}s")

    def _do_single_rr_request(self):
        payload = {"id": str(uuid.uuid4()), "timestamp": time.time()}

        self.after(
            0, lambda: self.draw_anim_dot(self.rr_cvs, 130, 100, 370, 100, "blue", 0.1)
        )

        start = time.time()
        res = requests.post(f"http://127.0.0.1:{HTTP_PORT}", json=payload, timeout=5)
        latency = (time.time() - start) * 1000
        if res.status_code == 200:
            self.ui_queue.put(("update_chart", latency, time.time()))
            self.ui_queue.put(("rr_anim_res",))

    def send_rr_single(self):
        threading.Thread(target=self._do_single_rr_request, daemon=True).start()

    def rr_spam_loop(self):
        while self.is_rr_spamming:
            self._do_single_rr_request()
            time.sleep(0.01)

    def toggle_rr_spam(self):
        self.is_rr_spamming = not self.is_rr_spamming
        if self.is_rr_spamming:
            self.rr_spam_btn.config(text="Berhenti Spam RR")
            threading.Thread(target=self.rr_spam_loop, daemon=True).start()
        else:
            self.rr_spam_btn.config(text="Spam Request")

    def send_ps_single(self):
        payload = {"id": str(uuid.uuid4()), "timestamp": time.time()}
        self.mqtt_client.publish(TOPIC, json.dumps(payload))

    def ps_spam_loop(self):
        while self.is_ps_spamming:
            self.send_ps_single()
            time.sleep(self.ps_delay)

    def toggle_ps_spam(self):
        self.is_ps_spamming = not self.is_ps_spamming
        if self.is_ps_spamming:
            self.ps_spam_btn.config(text="Berhenti Publish")
            threading.Thread(target=self.ps_spam_loop, daemon=True).start()
        else:
            self.ps_spam_btn.config(text="Publish Terus")

    def update_charts(self):
        now = time.time()
        window = 5.0

        rr_in_window = [t for t in self.rr_timestamps if t >= now - window]
        ps_in_window = [t for t in self.ps_timestamps if t >= now - window]

        rr_tput = len(rr_in_window) / window
        ps_tput = len(ps_in_window) / window

        self.ax1.clear()
        self.ax1.set_title("Latency (ms)")
        if self.rr_latency:
            self.ax1.plot(self.rr_latency, label="Req-Res", color="blue")
        if self.ps_latency:
            self.ax1.plot(self.ps_latency, label="Pub-Sub", color="orange")
        self.ax1.legend()

        self.ax2.clear()
        self.ax2.set_title("Throughput (msgs/sec) [5s window]")
        self.ax2.bar(
            ["Req-Res", "Pub-Sub"], [rr_tput, ps_tput], color=["blue", "orange"]
        )

        self.canvas_widget.draw()
        self.after(1000, self.update_charts)


if __name__ == "__main__":
    app = App()
    app.mainloop()
