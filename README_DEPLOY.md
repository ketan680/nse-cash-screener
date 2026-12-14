# NSE Cash Screener — Free Cloud Deploy Guide (4G/5G Android App, Bina PC Ke!)

Is package ko **Render.com (Free Tier)** par deploy karne ke baad aapko ek permanent **`https://...onrender.com`** link milega. Usse Android Chrome me kholte hi **1 click me Android App install** ho jayega aur **bina PC ke kahin bhi 4G/5G par** chalega!

## Step 1: GitHub par Upload Karein (2 Minutes)
1. Is ZIP file ko apne PC par extract karein.
2. [github.com](https://github.com) par login karein → upar **`+`** → **New repository** banayein (naam: `nse-cash-screener`, Private ya Public koi bhi).
3. Repository page par **"uploading an existing file"** link click karein.
4. Extracted folder ke andar ki **saari files aur `static` folder** drag-and-drop karke **Commit changes** click kar dein.

## Step 2: Render.com par Free Deploy Karein (2 Minutes)
1. [render.com](https://render.com) par **Continue with GitHub** se free account banayein.
2. Dashboard me **New + → Blueprint** (ya **Web Service**) click karein aur apni `nse-cash-screener` GitHub repo select karein.
3. **Apply / Create Web Service** click karein (Singapore region & Free plan `render.yaml` me already set hai).
4. ~1 minute me status **Live** ho jayega aur upar aapka permanent HTTPS link aa jayega:
   `https://nse-cash-screener-xxxx.onrender.com`

## Step 3: Android Phone par 1-Click App Install Karein
1. Phone ke **Chrome** browser me apna `https://...onrender.com` link kholein.
2. Upar yellow **Install** button (ya Chrome **3 dots ⋮ → Install app**) tap karein.
3. Aapke Android Home Screen par **NSE Cash Screener** ka proper full-screen app icon aa jayega!
4. App khulte hi background me sabhi ~3,600+ NSE listed companies ka Bhavcopy + `% DELIV` data auto-sync ho jayega.

> **Free Tier Note**: Render ka free server 15 minute inactive rehne par sleep ho jata hai; dobara app kholne par ~30 second me wake up hokar automatically sync ho jayega.
> **Disclaimer**: Yeh tool sirf educational aur informational screening ke liye hai. Investment decision se pehle SEBI-registered advisor se salah lein.
