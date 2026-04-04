# LyriSync

A fast, lightweight desktop app to sync **OpenLP lyrics** to **vMix** and **OBS** in real-time.

---

## ✨ Features

* ⚡ Ultra-fast updates using WebSockets (OpenLP)
* 🎚️ Multi-output support (vMix + OBS)
* 🧩 Multiple connections (matrix-style routing)
* 🖥️ Clean grey UI with connection cards
* 🔁 Auto reconnect & debounce system
* 💾 Save / Import / Export configurations
* 🧪 Built-in testing tools (OpenLP, vMix, OBS)
* 📦 Standalone `.exe` available (no Python needed)

---

## 🧠 How it works

LyriSync listens to **OpenLP WebSocket events**, detects slide changes, fetches the current slide via HTTP, and sends the text to:

* 🎥 **vMix titles** (via API)
* 📺 **OBS text sources** (via WebSocket)

Only updates when text changes → **super fast + efficient**

---

## 🚀 Quick Start

### Option 1: Use the EXE ([Download HERE](https://github.com/silvansan/LyriSync-3.0/blob/eaecc3dcac4f8f2282e6c2dc0571d5bbda36aeb3/LyriSync%203.0/LyriSync3.exe))

1. Download the `.zip` from the repository
2. Extract it
3. Run `LyriSync.exe`

👉 No installation required

---

### Option 2: Run from Python ([Download HERE](https://github.com/silvansan/LyriSync-3.0/blob/eaecc3dcac4f8f2282e6c2dc0571d5bbda36aeb3/LyriSync3.py))



#### Requirements

```bash
pip install websockets requests obs-websocket-py
```

#### Run

```bash
python.exe LyriSync3.py
```

---

## ⚙️ Setup

### 🎵 OpenLP

* Default HTTP port: `4316`
* Default WebSocket port: `4317`
* Use:

  * `127.0.0.1` if same PC
  * Local IP if different PC

---

### 🎥 vMix

* API URL:

```
http://YOUR-IP:8088/api
```

* Add mappings:

```
Input Name → Title Field
```

Example:

```
Lyrics → Message.Text
```

---

### 📺 OBS

* Enable WebSocket:

```
Tools → WebSocket Server Settings
```

* Default port: `4455`

* Create a **Text (GDI+)** source:

```
Lyrics
```

* Use same name in LyriSync

---

## 🔁 Multiple Outputs (Matrix Style)

Like vMix multi-inputs, you can:

* Add multiple connections
* Each connection → different outputs
* Route OpenLP → multiple vMix inputs / OBS setups

---

## 💾 Config

Saved automatically in:

```
AppData/Roaming/LyriSync/openlp_vmix_config.json
```

---

## 🧪 Testing

Each connection has:

* ✅ Test OpenLP
* ✅ Test vMix
* ✅ Test OBS

---

## 📦 EXE Build

Built using:

```
PyInstaller
```

Everything is bundled into a **single executable file**.

---

## 🤖 About this project

This project was:

* Designed by a real-world AV workflow need
* **Written with the help of AI (ChatGPT)**
* Refined for speed, reliability, and usability

---

## 🛠️ Future ideas

* Built-in log panel
* Web dashboard version

---

## ❤️ Credits

* OpenLP
* vMix
* OBS Studio
* obs-websocket

---

## 📬 Feedback

If you use this in production or church setup, feedback is very welcome 🙌

---

**Enjoy fast lyric syncing! 🚀**
