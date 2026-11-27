# 联合报装共沟施工的覆土与分户送用

fixtures/site.json 保存场地、设备和业务约定。fixtures/shift.ndjson 为合成班次记录，所有人、设备及凭据编号用于室内联调。

## 现场记录

所有横断面里程以 mm 表示。桩 A、B 在新旧站都有观测，杆前缀只标识所在基站，同一根线的平面和标高误差见 section。专业 try 的 ends 表示已取得连续压力证据的测试口，支路实际端点见 join。相邻覆盖段可共用测试口。cover_request 表示申请、tool_cover 表示器具实报，field_confirm 指带实体标识的现场检查。
在材料表中，共沟段包含开口与录入的几何、送用规则。access_paths 的每条路线列出必须仍可接近的开口。common_clearance_mm 是实物外壁净距最低要求，section 中的各段 surface_mm 是外壁的测得范围。旧断面、现行图、返工前送用回执可以同时存在。

## 本地回放

使用 Python 3.11 或更新版本，程序仅依赖标准库。在仓库根目录运行 `python3 -m unittest -v` 可检查数据与回放连接。运行 `python3 device_feed.py inspect` 查看设备消息数。`python3 device_feed.py serve` 在本机 9060 端口开启 HTTP 服务。可通过 --port、--trace 和 --outbox 调整监听端口、输入记录和发件文件。

设备信封每行包含 cursor、device、event 和 payload。cursor 从 1 开始，表示消息到达顺序；设备自身的时刻、序列和身份保留在 payload。可能晚到的现场消息按样本中的到达顺序回放。

GET /events 的 after 参数是最后读到的 cursor，缺省为 0，limit 在 1 到 250 之间。返回 events 以及可供下次读取的 after。POST /outbox 接收包含 device 和 payload 的 JSON 对象，返回 HTTP 202 表示发件已记入本地文件。实际设备的接收、读回和动作由各设备输入提供。
