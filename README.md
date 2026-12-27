# GitHub 动态推送插件

通过 GitHub API 监听用户动态、仓库动态（Issues/Commits/Releases）及组织项目动态，支持使用personal access token查询私有仓库，多会话独立订阅与定时推送。

> **作者**：[Norharbor](https://github.com/Norharbor)（言叶）　·　fork 自 [CecilyGao/astrbot_plugin_github_dynamics](https://github.com/CecilyGao/astrbot_plugin_github_dynamics) 并持续维护　·　更新记录见 [CHANGELOG.md](CHANGELOG.md)

---

## ⚒ 功能特性

- 👤 **用户动态**：监听指定 GitHub 用户的公开活动（Push、Issue、PR、Star、Fork 等）
- 📦 **仓库动态**：监听仓库的 Issues、Commits、Releases
- 🏢 **组织项目**：监听 GitHub Project V2 的卡片更新（新建、内容变更等）
- 🔒 **私有仓库支持**：使用 GitHub Personal Access Token 访问私有数据
- 🌐 **自建实例支持**：Gitea / Forgejo / Gogs 等自建仓库同样支持动态推送与 Releases 下载
- 🟢 **Gitee 支持**：gitee.com 与自建实例走同一条路（自动使用 `/api/v5`），可直接订阅其仓库
- 📢 **多会话独立订阅**：每个群聊/私聊可独立管理自己的订阅列表
- ⬇️ **Releases 下载推送**：仓库有新 Release 时自动下载附件到服务器并推送给订阅会话，支持合并发送与失败提示
- ⏱️ **增量推送**：基于游标记录，只推送新动态，避免重复
- 🔔 **@ 提醒**：可配置将 GitHub 用户名映射到 QQ 号，推送时 @ 相关人员
- ⚙️ **灵活配置**：轮询间隔、最大推送条目、时区、白名单等均可自定义
- 🏷️ **Release 版本可辨**：`gh dl` 发完附件后会补发一条 Release 标题与版本号提示；可在设置中选择「只下载正式版」或「包含预发布版」
- 📝 **推送详略可选**：`message_style` 可选详细（标题 + 时间 + 摘要 + 作者 + 链接）或简洁（只保留标题 + 时间 + 链接）

---

## ⌨️ 安装与配置

### 1. 安装插件

在 AstrBot WebUI 的插件管理页上传 Release 里的 zip 安装，或把插件文件夹 `astrbot_plugin_github_dynamics` 解压到 AstrBot 的 `data/plugins/` 目录，然后重启 AstrBot 或在 WebUI 重载插件。

### 2. 配置文件

在 AstrBot WebUI 中配置以下参数（或手动编辑 `data/star/astrbot_plugin_github_dynamics/_conf_schema.json` 对应项）：

| 配置项 | 类型 | 默认值 | 说明 |
|--------|------|--------|------|
| `github_token` | string | (空) | **必填**。GitHub Personal Access Token，需具有 `repo`、`read:org`、`user` 权限。 |
| `poll_interval` | int | 1800 | 轮询间隔（秒），建议不低于 600。 |
| `pushnow_batch_size` | int | 3 | `gh pushnow` 单条消息最多包含的仓库数，默认 3，超出自动分条发送。不带序号时若算下来会超过 2 条消息，则自动合并后再按 4000 字节上限分段。 |
| `max_entries` | int | 3 | 每次推送每个订阅项最多显示的新动态条数，0 为不限制。 |
| `message_style` | string | `detailed` | 推送消息详细程度：`detailed` 详细（标题 + 时间 + 摘要 + 作者 + 链接）；`concise` 简洁（只保留标题 + 时间 + 链接，下载描述省略更新说明正文）。影响定时轮询、`gh pushnow`、`gh check`、免打扰补发等文本推送。 |
| `timezone` | string | `Asia/Shanghai` | 显示动态时间所用的时区。 |
| `at_enable` | bool | `false` | 是否在推送消息中 @ 对应的 QQ 号。 |
| `username_qq` | list | `[]` | GitHub 用户名与 QQ 号的映射列表，格式见下方示例。 |
| `whitelist` | list | `[]` | 允许使用订阅命令的用户 ID 列表，为空则所有用户可用。 |
| `proxy` | string | (空) | 访问 GitHub 使用的代理地址，留空则跟随 AstrBot「系统设置 → 网络设置」中的代理。 |
| `dnd_enable` | bool | `false` | 免打扰总开关；也可在聊天里用 `gh dnd on` / `gh dnd off` 切换，两处是同一个开关。 |
| `dnd_start` | string | `23:00` | 免打扰开始时间（24 小时制 HH:MM）。 |
| `dnd_end` | string | `08:00` | 免打扰结束时间（24 小时制 HH:MM）；早于开始时间表示跨天，起止相同表示不生效。 |
| `download_push_enabled` | bool | `true` | 下载推送总开关。开启后，已用 `gh setdownload` 开启下载的仓库会自动下载并推送新 Release 附件，也可用 `gh download <仓库|序号>` 手动下载。下载订阅的仓库不再发普通 Releases 文本，而是按发布时间顺序发送「仓库描述 + 文件」，多个待发更新自动合并，超过条数阈值时分批发送。关闭总开关会立即删除已下载待发送的附件且不补发。 |
| `download_poll_interval` | int | 60 | Releases 下载扫描间隔（秒），独立于普通轮询，最低 30 秒。越小附件发出越快，但 GitHub API 调用越频繁。 |
| `download_limit_order` | string | `latest` | 新 Release 超过“每次最多推送条目数”时的下载选取方式：`latest` 从最新 N 个里取最新 1 个；`earliest` 从最早 N 个里取最新 1 个，更新的留到下一轮；选择 `earliest` 时，下载推送末尾会提示该仓库还有多少条未推送。 |
| `download_prerelease` | string | `include` | Release 是否含预发布版：`stable` 仅正式版（跳过预发布版，草稿始终跳过）；`include` 包含预发布版。统一作用于定时轮询的 Releases 文本推送、`gh pushnow`、`gh check`、`gh download` 与自动下载/开启下载基线。 |
| `download_max_file_mb` | int | 200 | 单个附件大小上限（MB）；超限的附件不下载，改为发送提示与 GitHub 下载地址。 |
| `download_msg_threshold` | int | 10 | 合并发送的消息条数阈值。一次合并的消息总数超过该值时改为分批发送（1 条描述 + 1 个文件各算 1 条）。 |
| `download_batch_size` | int | 10 | 分批发送时每批最多消息条数。 |
| `download_batch_interval` | int | 3 | 分批发送时的批间隔（秒），用于规避风控。 |
| `custom_hosts` | list | `[]` | 自建实例站点列表（Gitea / Forgejo / Gogs，Gitee 也走这里）；自动路由顺序为 GitHub → `custom_hosts` → 已有订阅站点 → 历史记录，自动识别到的自建站点会自动写回这里。 |
| `subscriptions` | template_list | `[]` | 订阅的持久化列表，由 `gh subscribe` / `gh unsubscribe` 自动维护，一般无需手动编辑。 |

#### `username_qq` 示例

```json
[
  "octocat:123456789",
  "torvalds:987654321"
]
```

## 📋 命令说明
所有命令均以 gh 开头，后跟空格分隔的子命令。可在群聊或私聊中使用。

| 命令 | 用法 | 说明 |
|------|------|------|
| `gh subscribe`（简写 `gh sub`） | `gh subscribe 用户名`<br>`gh subscribe 仓库名:事件类型`<br>`gh subscribe 组织名/项目编号` | 在当前会话添加一个监听目标。<br>仓库事件类型可选：issues、commits、releases，默认为 commits。<br>`issues` 事件只推送新建的 Issue（GitHub `/issues` 返回的 Pull Request 会被过滤）。<br>组织项目编号可在项目 URL 中看到（如 org/5）。 |
| `gh unsubscribe`（简写 `gh unsub`） | `gh unsubscribe 序号` | 取消当前会话中的某个订阅。序号通过 `gh list` 查看。 |
| `gh list` | `gh list` | 列出当前会话的所有订阅及其序号。 |
| `gh pushnow`（简写 `gh push`） | `gh pushnow` / `gh pushnow 序号` | 立即检查并推送每个订阅的最新 1 条动态（不等待轮询）。**免打扰时段也可以使用**：会越过免打扰直接推送，推送成功后把这批订阅的游标推进到当前最新，清除免打扰期间积累的待推送并重新累计，免打扰结束时不会重复补发。`gh pushnow` 每条消息默认最多 3 个仓库（`pushnow_batch_size`），若分组后预计超过 2 条消息，会自动合并成一条再按 4000 字节上限分段；`gh pushnow 序号` 只推送 `gh list` 中该序号的订阅（不合并、不分条）。下载订阅只发 Release 文本，不发附件；消息详略由 `message_style` 控制。 |
| `gh dnd [on/off/status]` | `gh dnd on` | 免打扰总开关，与设置页 `dnd_enable` 共用；不带参数查看当前状态与时段。 |
| `gh check` | `gh check 目标` | 临时查询指定目标的最新动态（不添加订阅），目标语法同 `gh subscribe`。 |
| `gh setdownload`（简写 `gh setdl`） | `gh setdownload <序号\|作者/仓库>` | 开启/关闭当前会话对指定仓库 Releases 的下载推送，序号通过 `gh list` 查看。仅对仓库订阅生效；首次开启以当前最新符合条件的 Release 为基线，不补历史（基线同样按 `download_prerelease` 筛选）。 |
| `gh download`（简写 `gh dl`） | `gh download 仓库` / `gh download 序号` | 仓库形式：立即下载并推送该仓库**最新一条**符合条件的 Release 的附件到当前会话，**无需订阅**（仍受全局 `download_push_enabled` 控制，不会自动订阅或开启下载）；序号形式：强制重新下载并发送当前会话**已订阅**仓库的**最近一条** Release（要求该仓库在订阅列表中且全局开关打开，不要求已开启下载推送）。附件发送完成后会补发一条含 Release 标题与版本号的提示；是否包含预发布版由 `download_prerelease` 决定。 |

提示：命令中的 <目标> 可以是用户登录名、仓库名（owner/repo，可加 :issues,commits,releases等）、组织项目（org/number）；Gitee 与自建实例都写 host/owner/repo 或完整地址，例如：

用户登录名：CecilyGao

仓库名：CecilyGao/astrbot_plugin_github_dynamics      事件类型：issues,commits

组织项目：AstrBotDevs/1

```
示例：
gh check CecilyGao
gh subscribe CecilyGao/astrbot_plugin_github_dynamics:issues,commits
gh subscribe facebook/react:releases
gh subscribe AstrBotDevs/1
```

自建实例（Gitea / Forgejo / Gogs）可以写 host/owner/repo 或完整地址；只要站点被记录过一次，之后只写 owner/repo 就会自动路由过去：

```
gh subscribe git.example.com/owner/repo:releases
gh check https://git.example.com/owner/repo
gh download https://git.example.com/owner/repo/releases

# 站点已记录后可以只写仓库
gh sub owner/repo:releases
gh dl owner/repo
```

插件先按 `https://<host>/api/v1` 探测，未命中再试 `/api/v5`（Gitee 用的就是这一档），命中后记住该站点的接口；访问自建实例不会携带 GitHub Token，附件下载同样走插件配置的代理。

Gitee 走的就是这条路，直接写 `gitee.com/owner/repo` 或完整地址即可：

```
gh subscribe gitee.com/baomidou/mybatis-plus:releases
gh check https://gitee.com/owner/repo
gh dl gitee.com/owner/repo
```

自动路由顺序：**GitHub → 自建实例**。只写 `owner/repo` 时先确认 GitHub 上是否存在（永远最高优先级），未命中才依次查 `custom_hosts` 配置的站点、当前已有订阅里出现过的站点、以及历史上用完整地址订阅过的站点（记在 KV 里，重启不丢）。用完整地址订阅、或自动路由命中自建实例后，插件会自动把该站点写进插件设置的 `custom_hosts`，设置页里能直接看到，也可以手动增删；想固定参与路由的站点同样在这里填。

## ⌛ 工作流程

- 用户在某个会话中通过 gh subscribe 添加监听目标，插件会立即初始化游标，记录该目标的“最新一条动态”。

- 后台定时轮询（默认 1800 秒）所有会话的所有订阅，通过 GitHub API 获取新动态。

- 发现新动态后，按订阅格式组装消息，推送到对应会话。用户也可手动使用 gh pushnow 立即推送每个订阅的最新 1 条动态（不带序号且预计超过 2 条消息时自动合并），或用 `gh pushnow 序号` 只推送 `gh list` 中指定序号的订阅。

- 使用 gh unsubscribe 可删除不再需要的订阅。

## 🌙 免打扰

在插件设置中开启 `dnd_enable`（或在聊天里发 `gh dnd on`）并配置 `dnd_start` / `dnd_end` 后，免打扰时段内插件会暂停轮询与自动推送（`gh pushnow` 仍可手动立即推送）；时段结束时自动执行一次统一获取，把期间所有新动态按会话合并发送。

- 支持跨天区间，例如 `23:00` 到 `08:00`。
- 免打扰期间不轮询，订阅游标不会前进；插件重载或机器人重启后，时段结束仍会补齐期间的更新，不会因重启丢失或重复通知。若在免打扰期间用 `gh pushnow` 手动推送，这些订阅的游标会推进到最新，期间积累的待推送被清除、之后重新累计（见下）。
- 若插件启动时免打扰已经结束，常规轮询会立即补发期间的新动态。
- 补发时会自动放宽单次条数上限（每个订阅最多扫描最近 50 条动态），并按长度分段发送，避免长消息被平台截断。
- `gh dnd on` / `gh dnd off` 可随时开关免打扰总开关，与设置页同步；`gh dnd` 查看状态。
- `gh list` 会显示当前免打扰状态（关闭时也会显示）。`gh pushnow` 在免打扰期间不会拒绝：会越过免打扰立即推送，推送成功后把这批订阅的游标推进到当前最新，清除免打扰期间积累的待推送并重新开始累计，免打扰结束时不会重复补发已推过的内容。
- `gh check` 是即时查询，不受免打扰影响。
- 免打扰期间若有订阅的仓库失效，取消订阅的通知会先积压，等免打扰结束后再发送（插件重启后也会补发）。

## ⬇️ Releases 下载推送

后台默认开启下载推送，也可通过 `download_push_enabled` 全局关闭；该开关只控制附件下载，**不会自动为任何仓库开启下载**。对已订阅的仓库执行 `gh setdownload <序号|作者/仓库>`（简写 `gh setdl`）即可开启该会话的 Releases 附件下载，再执行一次关闭；`gh download owner/repo`（简写 `gh dl owner/repo`）则是立即下载并推送该仓库最新一条 Release，不需要订阅，也不会改变订阅或下载开关。手动推送只发附件，只有附件超限或下载失败时才会把提示与下载地址合并成一条消息；附件发送完后会补发一条「📦 下载完成：仓库 / 🏷️ Release 标题（版本号）/ 🔗 链接」提示，文件本身没写版本也能确认下载的是哪一版。

全局关或仓库未开启下载时，只正常推送 Releases 文本；仅全局开+仓库开时，该仓库不再发普通 Release 文本，改由下载队列发送「描述 + 文件」。关闭总开关会立即删除已下载待发送的附件，且这些更新不会在重新开启后补发。

- **发现与下载**：下载巡检独立于普通轮询，默认每 60 秒（`download_poll_interval`，最低 30 秒）检查已开启下载的仓库，发现新 Release 立即下载。每轮只挑 1 个 Release 下载：新 Release 未超过 `max_entries` 时取最新一个；超过时按 `download_limit_order` 决定——`latest` 取最新 N 个里最新的 1 个，`earliest` 取最早 N 个里最新的 1 个，并把更新的版本留到下一轮。选择 `earliest` 时，该仓库的下载推送末尾会追加一条「还有 N 条更新未推送，下一轮继续」的提示。下载时不缓存 URL、不重复使用旧文件；免打扰期间也照常扫描与下载。
- **预发布版**：`download_prerelease` 设为 `stable` 时只用正式版（跳过 GitHub 标记为 Pre-release 的版本，草稿始终跳过）；默认 `include` 包含预发布版。该设置统一作用于所有 Releases：定时轮询的 Releases 文本推送、`gh pushnow`、`gh check`、`gh download` 与自动下载/开启下载基线。
- **多会话广播**：同一仓库被多个会话订阅时，每个会话都会收到各自的一份附件；每个会话的下载与发送状态相互独立。
- **发送格式**：按仓库发布时间从早到晚排序；每个仓库先发送描述文本（仓库、版本、发布时间、说明、链接；`message_style` 为 `concise` 时省略更新说明正文），再逐个发送附件，单条更新也遵循「先描述后文件」。同一会话累计到 2 个及以上仓库更新时合并成一轮发送。附件使用原始文件名（如 `foxhound-windows-x64.zip`），描述文本中已明确标注所属仓库。
- **风控分批**：合并消息按条数计算（1 条描述 + 1 个文件各算 1 条）。总数超过 `download_msg_threshold` 时，按 `download_batch_size` 每批发送，并在批间等待 `download_batch_interval` 秒。
- **免打扰**：免打扰期间下载照常执行，只是不发送消息；时段结束后按获取到的更新名单依次补发。下载失败通知不受免打扰影响，仍会正常推送。
- **手动下载**：`gh download owner/repo`（简写 `gh dl owner/repo`）立即下载并推送该仓库最新一条 Release，不需要订阅，只校验全局开关；`gh download <序号>`（简写 `gh dl <序号>`）重新下载并发送当前会话已订阅仓库的最近一条 Release（校验订阅与全局开关，不要求该仓库已开启下载推送）。两者都会先清掉该条旧记录与旧文件再重新入队，只发送附件、不重复发送仓库描述，附件发送完后补发一条含 Release 标题与版本号的提示。手动下载**不受免打扰限制，立即发送**。
- **下载失败**：不做自动重试；立即在该订阅会话单独发送一条失败通知，包含仓库、版本、文件名、失败原因与**下载地址**，可直接复制地址手动下载。通知不受免打扰限制，仍会正常推送。
- **自动清理**：附件成功发送后立即删除服务器本地文件；退订或关闭下载推送时也会清理对应的待发送文件与状态，避免占用磁盘。
- **大小限制**：超过 `download_max_file_mb` 的附件不下载，改为在该会话单独发送一条提示（文件名、实际大小、上限）并直接附上 GitHub 下载地址，方便手动获取。
- **源码归档说明**：Release 里的源码归档链接（URL 含 `/archive/`，Gitee 为 `/archive/refs/...`）匿名下载常被要求登录验证，因此这类附件不下载，而是在会话中发送「📎 文件名 无法自动下载 + 下载地址」提示；Release 描述文本照常推送。
- **日志**：扫描、登记下载、开始/完成下载、失败提示、合并条数与分批、文件发送与删除都会写入 AstrBot 日志（前缀 `[GitHubDynamics]`），可在 AstrBot 日志页或 `data/logs/astrbot.log` 查看。

## ‼️ 注意事项

- Token 权限：监听私有仓库需 token 包含 repo 范围；监听组织项目需 read:org；监听用户公开动态仅需 user（但一般 token 默认有基础权限）。

- API 速率限制：使用 Token 时每小时有 5000 次请求额度（普通用户为 60 次）。插件每次轮询会为每个订阅发起若干请求，请合理设置 poll_interval 避免超限。

- 组织项目支持：仅支持 Project V2（即新版项目面板），不支持旧的 Projects (classic)。项目编号可在项目 URL 中看到（/org/projects/数字）。

- 用户动态：只获取用户公开的事件。私有仓库事件需要 token 有相应权限且用户有访问权。

- @ 提醒：需要在配置中开启 at_enable 并提供 username_qq 映射，否则推送消息中不会出现 @。

- 仓库失效：订阅的仓库返回 404（已删除、改名或 token 无权访问）时，插件会自动取消该仓库的订阅、清理待发送附件，并在每个受影响会话发送一次「❌ <owner/repo> 在 <几月几日几时几分> 失效，自动取消订阅」。若此时处于免打扰，通知会先积压，等免打扰结束后再发送（插件重启后也会补发）。
- DMCA 下架：仓库返回 HTTP 451（因 DMCA 被下架）时，插件同样会自动取消所有会话对它的订阅、清理待发送附件，并发送「❌ <owner/repo> 仓库已被DMCA，自动取消订阅」（免打扰期间延后到结束后发送）。
- 长消息：`gh pushnow`、免打扰补发等汇总消息可能较长，插件会自动按 UTF-8 字节切分，单段不超过 4000 字节（约 1300 个汉字），段间间隔 0.8 秒；切分优先落在订阅分节处，每条消息从一个完整仓库开始，单个仓库内容过长时续段会带「（续）」标题；如果仍被平台拒绝，请稍后重试或减少订阅数量。

## ⁉️ 常见问题

- 为什么我订阅了用户，但收不到他的任何动态？

    请确认该用户最近有公开活动。如果是私有仓库的活动，需要 token 有 repo 权限且你的账户能访问该仓库。可以尝试下面的curl检测你的token是否有权访问
```bash
curl -H "Authorization: token ghp_1145141919810" "https://api.github.com/repos/组织名/仓库名/事件（issues, commits, releases）"
```


- 订阅仓库后，推送的内容包含大量旧数据？

    首次订阅时会自动初始化游标，仅获取“最新一条动态”作为基准，后续只会推送新动态。如果仍出现问题，可删除订阅重新添加。


- 如何获取组织项目的编号？

    打开项目板，浏览器地址栏类似 https://github.com/orgs/xxx/projects/5，最后的数字 5 就是项目编号。


- 轮询间隔太短会不会触发 GitHub API 限流？

    每个订阅每次轮询会请求 1 次（或少量分页）。建议至少 600 秒（10 分钟），默认 1800 秒（30 分钟）是安全的。


- 我可以在多个群聊中订阅同一个目标吗？

    可以。每个会话的订阅是独立的，互不影响。

## 📁 开源协议
本项目采用 [GNU Affero General Public License v3.0](LICENSE)（AGPL-3.0）协议，详见 `LICENSE`。

版权所有 © 2026 Norharbor（言叶）；原插件 © CecilyGao。

## 🙏 致谢 / 鸣谢

- 感谢 [CecilyGao](https://github.com/CecilyGao) 创作原插件 [astrbot_plugin_github_dynamics](https://github.com/CecilyGao/astrbot_plugin_github_dynamics)，并感谢所有为上游贡献过的开发者——本项目 fork 自上游并在此基础上持续维护。

- 感谢 astrbot_plugin_private_github 与 astrbot_plugin_listen_github 的设计，感谢原插件作者 [aliveriver](https://github.com/aliveriver) 与协作者 [Kingcq](https://github.com/kingcxp) 的贡献！

- 感谢 [reminder 插件](https://github.com/Foolllll-J/astrbot_plugin_reminder) 的设计思路与架构启发，为本插件的多会话订阅管理提供了重要参考。

- 感谢 [AstrBot Team](https://github.com/AstrBotDevs/AstrBot) 提供插件框架与文档支持。
