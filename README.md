# 联合报装共沟施工的覆土与分户送用

fixtures/site.json 保存场地、设备和业务约定。fixtures/shift.ndjson 为合成班次记录，所有人、设备及凭据编号用于室内联调。

## 现场记录

所有横断面里程以 mm 表示。桩 A、B 在新旧站都有观测，杆前缀只标识所在基站，同一根线的平面和标高误差见 section。专业 try 的 ends 表示已取得连续压力证据的测试口，支路实际端点见 join。相邻覆盖段可共用测试口。cover_request 表示申请、tool_cover 表示器具实报，field_confirm 指带实体标识的现场检查。
在材料表中，共沟段包含开口与录入的几何、送用规则。access_paths 的每条路线列出必须仍可接近的开口。common_clearance_mm 是实物外壁净距最低要求，section 中的各段 surface_mm 是外壁的测得范围。旧断面、现行图、返工前送用回执可以同时存在。

## 本地回放

使用 Python 3.11 或更新版本，程序仅依赖标准库。在仓库根目录运行 `python3 -m unittest -v` 可检查数据与回放连接。运行 `python3 device_feed.py inspect` 查看设备消息数。`python3 device_feed.py serve` 在本机 9060 端口开启 HTTP 服务。可通过 --port、--trace 和 --outbox 调整监听端口、输入记录和发件文件。

设备信封每行包含 cursor、device、event 和 payload。cursor 从 1 开始，表示消息到达顺序；设备自身的时刻、序列和身份保留在 payload。可能晚到的现场消息按样本中的到达顺序回放。

GET /events 的 after 参数是最后读到的 cursor，缺省为 0，limit 在 1 到 250 之间。返回 events 以及可供下次读取的 after。POST /outbox 接收包含 device 和 payload 的 JSON 对象，返回 HTTP 202 表示发件已记入本地文件。实际设备的接收、读回和动作由各设备输入提供。

## 现场联调服务

field_service.py 把设备消息汇成一本台账，窗口据此给每户答复下一步。`python3 field_service.py replay fixtures/shift.ndjson` 回放整班记录，输出每户答复、盖沟裁决和监理清单。`python3 field_service.py serve --port 9070 --trace fixtures/shift.ndjson` 在本机 9070 端口开启查询服务；加 `--feed http://127.0.0.1:9060` 持续跟随设备回放，`--notify` 把盖沟裁决和窗口答复回投到设备发件。班组也可用 POST /report 直接上报 `{"device","event","payload"}`，响应里带本次裁决。

查询地址：GET /window/<户> 每户下一步；GET /customers 逐户一览；GET /covers 盖沟申请与执行；GET /supervisor 待复测区段、揭开核查、未认领断面和开口状态；GET /openings 开口状态；GET /events 台账（after/limit 翻页，可追查早前告知商户的安排）。

台账规则：

- 断面里程按重叠标桩换算到现行坐标系，重叠不足两个标桩的断面入待澄清队列，补齐后自动重审；里程与端点标桩对不上的断面不予认领。
- 净距按测得外壁范围叠加两个专业的误差：最坏情形达标为已证实，仅有利解释达标为待复测（列入监理清单并给出仍可用的复测路径），最好情形也不达标为不合格。打压等试验只证明压力区间，不能代替净距测量。
- 盖沟申请要求分段净距已证实、在场专业都有连续试验覆盖，且不封死任何接头仅剩的取证口；同时提交的申请按到达先后裁决，不会各自批准。脱机期间的盖沟由器具读回加班组实物确认归属，确认前开口状态未知，不能作为确定可用的补测路径；已覆盖未证实净距的区段列入揭开核查并标出受影响专业。
- 送用只按已有连续试验和实际到户连接逐户核发。调线后旧版图上的接头失效，需按现行图重报；返工影响按共用分支或单户末段记入台账。

逐户答复类别：可完成该项接入（ready）、已核发且依据仍有效（issued_valid）、已核发需复核（issued_review）、同一专业也要暂停（blocked）、待现场上报（pending）；户级小结会标出"只待另一专业"。
