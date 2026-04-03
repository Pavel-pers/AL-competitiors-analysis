"""Creates a Chrome extension for proxy authentication."""
import json
import os
import zipfile
from pathlib import Path


def create_proxy_auth_extension(proxy_host, proxy_port, proxy_user, proxy_pass, ext_dir=None):
    """Create a Chrome extension that handles proxy authentication.
    Returns the path to the extension directory.
    """
    if ext_dir is None:
        ext_dir = f"/tmp/proxy_ext_{proxy_port}"

    os.makedirs(ext_dir, exist_ok=True)

    manifest = {
        "version": "1.0.0",
        "manifest_version": 3,
        "name": "Proxy Auth",
        "permissions": ["webRequest", "webRequestAuthProvider"],
        "host_permissions": ["<all_urls>"],
        "background": {"service_worker": "background.js"},
    }

    background_js = f"""
chrome.webRequest.onAuthRequired.addListener(
    function(details, callbackFn) {{
        callbackFn({{
            authCredentials: {{
                username: "{proxy_user}",
                password: "{proxy_pass}"
            }}
        }});
    }},
    {{urls: ["<all_urls>"]}},
    ["asyncBlocking"]
);
"""

    with open(os.path.join(ext_dir, "manifest.json"), "w") as f:
        json.dump(manifest, f, indent=2)

    with open(os.path.join(ext_dir, "background.js"), "w") as f:
        f.write(background_js)

    return ext_dir


if __name__ == "__main__":
    ext = create_proxy_auth_extension("mproxy.site", "20658", "Zye5NY", "TUjYh7Hes6Du")
    print(f"Extension created at: {ext}")
