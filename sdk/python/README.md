# circle-codex

Unofficial fork of the OpenAI Codex Python SDK. It bundles a Codex CLI build
that adds built-in xAI (Grok), OpenRouter, and Hugging Face model providers.

This project is not affiliated with, endorsed by, or supported by OpenAI,
xAI, OpenRouter, or Hugging Face. It is built from <https://github.com/ashish447344/codex>, a fork of
<https://github.com/openai/codex>.

Build Python applications that start Codex threads, run turns, stream progress,
and control workspace access.

## Install

Install the SDK:

```bash
pip install circle-codex
```

Prebuilt runtime wheels (`circle-codex-cli-bin`) are published for macOS
(Apple silicon and Intel) and Linux (x86_64 and aarch64, glibc and musl).
Windows is not supported.

The import package keeps the upstream name `openai_codex`, so do not install
this package into the same environment as the official `openai-codex`.

## Quickstart with xAI

Set `XAI_API_KEY` in your environment, then select the xAI provider and its
endpoint. The built-in providers have no default base URL, so `base_url` is
required:

```python
from openai_codex import Codex, CodexConfig, Sandbox

config = CodexConfig(
    config_overrides=(
        'model_provider="xai"',
        'model_providers.xai.base_url="https://api.x.ai/v1"',
        'model="grok-4.7"',
    ),
)

with Codex(config) as codex:
    thread = codex.thread_start(sandbox=Sandbox.workspace_write)
    result = thread.run("Explain this repository in three bullets.")
    print(result.final_response)
```

## Quickstart with OpenRouter or Hugging Face

Both providers ship with a catalog of open-weight coding models (Kimi K3,
GLM-5.3, DeepSeek V4.1 Flash, MiniMax M3.1 Flash, Qwen3.8, and others). Set
the provider's key, then select it by ID and set its base URL:

| Provider | `model_provider` | Key variable | Base URL | Example `model` |
| --- | --- | --- | --- | --- |
| OpenRouter | `openrouter` | `OPENROUTER_API_KEY` | `https://openrouter.ai/api/v1` | `moonshotai/kimi-k3` |
| Hugging Face Inference Providers | `huggingface` | `HF_TOKEN` | `https://router.huggingface.co/v1` | `moonshotai/Kimi-K3` |

```python
from openai_codex import Codex, CodexConfig, Sandbox

config = CodexConfig(
    config_overrides=(
        'model_provider="openrouter"',
        'model_providers.openrouter.base_url="https://openrouter.ai/api/v1"',
        'model="z-ai/glm-5.3"',
    ),
)

with Codex(config) as codex:
    thread = codex.thread_start(sandbox=Sandbox.workspace_write)
    result = thread.run("Explain this repository in three bullets.")
    print(result.final_response)
```

The Hugging Face token needs the "Make calls to Inference Providers"
permission.

`xai`, `openrouter`, and `huggingface` are built-in IDs. Their
`[model_providers.<id>]` entry in `config.toml` accepts only `base_url`, which
must be set for the provider you select; loading the config fails
without it:

```toml
model_provider = "openrouter"

[model_providers.openrouter]
base_url = "https://openrouter.ai/api/v1"
```

## Quickstart

The SDK reuses your existing Codex authentication when one is already
available:

```python
from openai_codex import Codex

with Codex() as codex:
    thread = codex.thread_start()
    result = thread.run("Explain this repository in three bullets.")
    print(result.final_response)
```

`thread.run(...)` returns a `TurnResult` containing the final response,
collected items, and token usage.

## Authentication

Existing Codex authentication is reused automatically. To start ChatGPT
browser login explicitly:

```python
from openai_codex import Codex

with Codex() as codex:
    login = codex.login_chatgpt()
    print(login.auth_url)
    print(login.wait().success)
```

For device-code login:

```python
with Codex() as codex:
    login = codex.login_chatgpt_device_code()
    print(login.verification_url, login.user_code)
    login.wait()
```

For API-key login:

```python
with Codex() as codex:
    codex.login_api_key("sk-...")
```

## Built-In Help

Use Python's standard `help(openai_codex)`, `help(Codex)`, or
`python -m pydoc openai_codex` documentation tools.

## Documentation

The SDK API is the same as upstream, so the upstream guides apply:

- [Getting started](https://github.com/openai/codex/blob/main/sdk/python/docs/getting-started.md)
- [API reference](https://github.com/openai/codex/blob/main/sdk/python/docs/api-reference.md)
- [Untrusted external messages](https://github.com/openai/codex/blob/main/sdk/python/docs/api-reference.md#externalmessage)
- [FAQ](https://github.com/openai/codex/blob/main/sdk/python/docs/faq.md)
- [Examples](https://github.com/openai/codex/blob/main/sdk/python/examples/README.md)

Where those guides say `pip install openai-codex`, use `pip install circle-codex`.

The package is licensed under the
[Apache License 2.0](https://github.com/ashish447344/codex/blob/main/LICENSE),
the same license as upstream. See the repository
[NOTICE](https://github.com/ashish447344/codex/blob/main/NOTICE) for attribution.
