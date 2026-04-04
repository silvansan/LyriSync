# 🎶 LyriSync

**Seamless OpenLP → vMix / OBS Lyric Synchronisation**

LyriSync is a lightweight desktop application that automatically syncs **OpenLP lyrics and slides** directly into **vMix title fields and OBS text sources — in real time.**

Designed for **churches, worship teams, livestream operators, and media volunteers**, LyriSync helps integrate OpenLP with modern production workflows while keeping performance extremely efficient.

---

# ❗ The Problem

OpenLP provides:

* 🎥 Video output
* 🌐 Browser output

But both approaches have limitations:

### ❌ Video / NDI Capture

* Heavy on resources
* Fixed layout
* Not reusable (projector ≠ lower third)

### ❌ Browser Input in vMix

* Limited flexibility
* Noticeable latency
* Styling constraints

---

# ✅ The Solution: LyriSync

LyriSync listens to **live slide changes in OpenLP** and instantly updates:

* 🎥 vMix title fields
* 📺 OBS text sources

✔ No plugins inside OpenLP
✔ No scripting inside vMix
✔ Works on same PC or local network
✔ Ultra-fast & lightweight
✔ Multiple parallel connections

---

# ✨ Key Features

## 🔗 Multiple Connections (Matrix Style)

Create multiple independent connections:

➡ OpenLP → multiple vMix instances
➡ OpenLP → multiple OBS setups
➡ Mix & match freely

Each connection can:

* Target a different OpenLP instance
* Update different outputs
* Be enabled/disabled independently

---

## ▶ Per-Connection Control

* Start / Stop each connection
* Global Start All / Stop All
* Live status:

  * Idle
  * Connecting
  * Running
  * Stopped
  * Error

---

## 🔀 Flexible Output Mapping

### 🎥 vMix

Map one slide to:

* One title field
* OR multiple fields

Example:

```
OpenLP → Lyrics
vMix → Message.Text
vMix → Line2.Text
```

### 📺 OBS

* Update multiple **Text sources simultaneously**
* Perfect for:

  * Lower thirds
  * Stage screens
  * Confidence monitors

---

## 🧩 Connection Management

* Add / delete connections
* Reorder (Move Up / Down)
* Clean card-based UI

---

## 📂 Import / Export Config

* Save setup as JSON
* Load on another machine

Perfect for:

* Multi-site churches
* Backup setups
* Volunteer laptops

---

## 🧪 Built-in Testing

* ✅ Test OpenLP
* ✅ Test vMix
* ✅ Test OBS

Quickly diagnose issues

---

## 💾 Auto Save

* Configuration saved automatically
* Restored on launch

---

# 🚀 Quick Start

## 📦 Download

👉 Download the latest release from GitHub (ZIP with EXE included)

1. Download the `.zip`
2. Extract it
3. Run `LyriSync.exe`

👉 No installation required

---

## 🐍 Run from Python (optional)

```bash
pip install websockets requests obs-websocket-py
python lyrisync.py
```

---

# ⚙️ Setup Guide

## 🎵 OpenLP

* HTTP: `4316`
* WebSocket: `4317`

Use:

* `127.0.0.1` (same PC)
* or local IP (different PC)

---

## 🎥 vMix

API:

```
http://YOUR-IP:8088/api
```

---

## 📺 OBS

Enable WebSocket:

```
Tools → WebSocket Server Settings
```

Default port: `4455`

Create text sources like:

```
Lyrics
LowerThirdLyrics
```

---

# 🛠 Typical Use Cases

* Worship lyrics → vMix lower thirds
* Lyrics → projector + livestream simultaneously
* Scripture verses → separate titles
* Multilingual outputs
* Confidence monitors
* Clean broadcast overlays

---

# 👥 Who Is It For?

* Churches & worship teams
* Livestream operators
* Media volunteers
* Technical directors

---

# 📦 EXE Build

Built using:

```
PyInstaller
```

✔ Single file
✔ Portable
✔ Included in repository ZIP

---

# 🔐 License

This project is licensed under the **MIT License**.

You are free to:

* Use
* Modify
* Distribute

👉 As long as credit is given to the original author.

---

# 🤖 About This Project

This application was **built with the help of AI (ChatGPT)**.

But:

* The idea
* The workflow
* The real-world use case

…come from actual production needs.

> In 2025, you don’t need to be a traditional coder.
> You need a problem, an idea — and a good AI partner.

---

# 🙌 Support & Feedback

If you use this in production, feedback is very welcome 🙌

* Feature ideas
* Bug reports
* Workflow improvements

---

# 🎶 LyriSync

**Less clicking. More worship. Better streams.**

---

## 📸 Screenshots



<img width="1117" height="948" alt="LyriSync 3 1 Fast" src="https://github.com/user-attachments/assets/8333c3cc-da01-4ec8-ad73-7cab25ccfe36" />
---<img width="1298" height="758" alt="OBS Overlay" src="https://github.com/user-attachments/assets/a8da5b81-cf47-49d1-aefe-12d4556719da" />

## 📬 Contact

If you have ideas or want to improve the app:

👉 Reach out via email (add yours here)
