# 🎶 LyriSync

**OpenLP → vMix / OBS lyric sync (real-time)**

LyriSync is a lightweight desktop app that sends **OpenLP live lyrics** directly to **vMix titles** and **OBS text sources** — instantly.

---

## ⚡ Why

No more:
- Screen capture
- Browser inputs
- Laggy overlays

Just clean text → directly into your production.

---

## 🚀 Features

- Real-time sync from OpenLP
- Works with **vMix** and **OBS**
- Multiple connections (mix setups freely)
- Multiple outputs per connection
- Ultra-fast (WebSocket + smart updates)
- No plugins required

---

## 🧩 How it works

OpenLP → LyriSync → vMix / OBS

- Listens to OpenLP live slide changes
- Sends text only when it changes
- Keeps everything in sync automatically

---

## ▶️ Quick Start

1. Download the latest release  
2. Run `LyriSync.exe`  
3. Configure:
   - OpenLP IP
   - vMix API (`http://localhost:8088/api`)
   - OBS WebSocket (port `4455`)

Done.

---

## 🛠 Use cases

- Lyrics → livestream lower thirds  
- Lyrics → projector + stream  
- Scripture overlays  
- Multilingual outputs  

---

## ⚡ What's new in 3.5

- **Much faster:** next slide reaches vMix and OBS in about 20 ms instead of about 145 ms, and a new song in about 190 ms instead of about 360 ms (measured with a simulated OpenLP, vMix and OBS on one PC).
- One OBS connection stays open instead of reconnecting on every slide.
- vMix and OBS (and every vMix input) are updated in parallel.
- Fast clicks no longer lose the last slide.
- `localhost` is sent to `127.0.0.1`, which avoids a Windows IPv6 delay.
- Each connection shows the time from OpenLP to your outputs (⚡ ms).
- New modern UI with dark, light and system themes.

![LyriSync 3.5](Screeshots/LyriSync%203.5.png)

---

## 📦 Build (optional)

```bash
pip install -r requirements.txt pyinstaller
pyinstaller --noconfirm --onefile --windowed --icon LyriSync3.ico --collect-data customtkinter LyriSync3-5.py
```
