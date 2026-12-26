# Colombo

[![codecov](https://codecov.io/gh/gaulatti/colombo/branch/main/graph/badge.svg)](https://codecov.io/gh/gaulatti/colombo)

**Take the picture. It's in the CMS.**

Colombo lets photographers send pictures straight from the camera to their newsroom's CMS. The camera connects over FTP, which many professional cameras already support, so there is no card to pull, laptop to open, or upload form to fill in.

```text
camera ── FTP ──▶ Colombo ──▶ newsroom storage ──▶ CMS, under the right assignment
```

## For photographers

Your newsroom gives you four things. Enter them once in the camera's FTP settings:

| Camera setting | Value |
| --- | --- |
| Server | The address from your newsroom |
| Port | `2121`, unless told otherwise |
| Username | Your newsroom's username |
| Password | The key from your newsroom's CMS |

Turn **passive mode** on, leave the destination folder at the root, and shoot. The key tells the CMS which assignment the pictures belong to.

When the camera says a picture was sent, Colombo has it safely on disk. If storage or the CMS is temporarily down, Colombo keeps retrying, so you can keep shooting.

[Camera setup and troubleshooting →](https://github.com/gaulatti/colombo/wiki/Camera-Setup)

## For newsrooms

Colombo is not tied to any CMS or language. Yours needs to do two things over HTTP:

1. **Check a key** and answer with the assignment and temporary Amazon S3 credentials.
2. **Receive a notice** when a picture has arrived.

The CMS stays in charge of who can send, where pictures go, and how files are named. One Colombo server can serve several newsrooms.

[The CMS contract →](https://github.com/gaulatti/colombo/wiki/CMS-Integration) · [Recipes, including WordPress →](https://github.com/gaulatti/colombo/wiki/CMS-Recipes)

## Try it

With Docker, this starts Colombo with a stand-in CMS and storage:

```bash
docker compose up --build --wait
```

Then follow [the local walkthrough](https://github.com/gaulatti/colombo/wiki/Development#send-a-test-picture) to send a test picture the way a camera would.

## Documentation

Everything else is in the [wiki](https://github.com/gaulatti/colombo/wiki): [running a server](https://github.com/gaulatti/colombo/wiki/Deployment), [configuration](https://github.com/gaulatti/colombo/wiki/Configuration), [uploading from an app](https://github.com/gaulatti/colombo/wiki/HTTP-Upload), [architecture](https://github.com/gaulatti/colombo/wiki/Architecture), and [development](https://github.com/gaulatti/colombo/wiki/Development).
