import urllib.request

url = "https://raw.githubusercontent.com/Waikato/moa/master/moa/src/main/java/moa/classifiers/core/driftdetection/ADWIN.java"
try:
    print("Fetching ADWIN.java from MOA...")
    req = urllib.request.Request(
        url, 
        headers={'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'}
    )
    with urllib.request.urlopen(req) as response:
        code = response.read().decode('utf-8')
    with open("ADWIN_downloaded.java", "w") as f:
        f.write(code)
    print("Success! Wrote", len(code), "bytes to ADWIN_downloaded.java.")
except Exception as e:
    print("Error during download:", e)
