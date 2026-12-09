# Examples

Runnable examples for the `arkruntime` Go SDK. Set `ARK_API_KEY` and, for most examples, `ARK_MODEL` to a model ID available in your account.

Run commands from the repository root:

```bash
export ARK_API_KEY=...
export ARK_MODEL=...
cd examples
go run ./volc/responses/basic
```

Cloud-specific examples are grouped by cloud:

- [`volc/`](./volc) uses `NewVolcClientWithApiKey` and Volcengine China model IDs.
- [`byteplus/`](./byteplus) uses `NewByteplusClientWithApiKey` and BytePlus model IDs.

The paired multimodal and sparse embedding examples default to `doubao-embedding-vision-251215` / `skylark-embedding-vision-251215`. The paired image examples default to `doubao-seedream-5-0-pro-260628` / `dola-seedream-5-0-pro-260628`. The paired video-generation examples default to `doubao-seedance-2-0-fast-260128` / `dreamina-seedance-2-0-fast-260128`.

MCP is available in both clouds and its examples explicitly send `ark-beta-mcp: true`. Other built-in tools are CN-only: Web Search sends `ark-beta-web-search: true`, and Doubao App sends `ark-beta-doubao-app: true`.

The [`self_hosted_worker/`](./self_hosted_worker) example runs a local Managed Agents worker for an existing self-hosted environment. It requires `MA_ENVIRONMENT_ID`; the client defaults to `https://ark.cn-beijing.volces.com/api/v3`.

The [`self_hosted_mcp_worker/`](./self_hosted_mcp_worker) example discovers tools from a local MCP server, prints their schemas as Agent custom tool declarations for manual configuration, and executes calls through a self-hosted worker. It is an isolated Go 1.23 module so MCP dependencies do not change the core SDK or the other examples.

## Audio generation

The [audio generation example](./volc/audiogeneration) uses the synchronous
`GenerateAudio` API. Set `ARK_API_KEY` and `ARK_MODEL` to an audio-capable model or
endpoint in your account, plus a service-accessible input URL. From `examples/`:

```bash
export ARK_AUDIO_URL=https://example.com/your-input.wav
go run ./volc/audiogeneration -scene reference
go run ./volc/audiogeneration -scene separation

export ARK_VIDEO_URL=https://example.com/your-input.mp4
go run ./volc/audiogeneration -scene dubbing
```

Replace the placeholder URLs with your own media. Dubbing targets English and
requests the dubbed video and SRT subtitles; edit `TargetLanguage` or `Include`
for other outputs. Each command makes an API request. To use BytePlus, change the
client factory to `NewByteplusClientWithApiKey` and use a model available there.

Compile all cloud examples without making API calls with `cd examples && go build ./...`. The structured-output Chat examples marshal the JSON Schema into the generated `Schema` field.

[`volc/systemone/`](./volc/systemone) evaluates questions against shared state with
`EvaluateSystemOne`. Set `ARK_MODEL` to a model supporting System One. The example
passes the temporary `ark-beta-systemone-api: true` header explicitly; the client
does not inject it. Run `go run ./volc/systemone` from `examples/`.
