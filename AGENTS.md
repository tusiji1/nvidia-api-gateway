# AGENTS.md - 项目协作规则

## 自定义 Fork 工作流

本项目按“用户 fork + 本地定制分支”的方式维护：既要持续跟进主仓库更新，也要保留本项目自己的线上定制改动。

当前约定的远端地址：

```text
origin    git@github.com:tusiji1/nvidia-api-gateway.git
upstream  https://github.com/YuJunZhiXue/nvidia-api-gateway
```

除非用户明确另有要求，默认使用以下分支模型：

```text
upstream/<default-branch>  官方主仓库，只同步，不直接修改
origin/main                用户 fork 的主分支，尽量保持接近 upstream
origin/local/custom        用户长期定制分支，用于承载本项目改动和线上部署
```

## 分支职责

- `upstream/<default-branch>` 是官方更新来源。
- `origin/main` 应保持干净并尽量贴近 upstream。除非用户明确要求，不要把本地私有改动放到这里。
- `local/custom` 是长期定制分支。网关相关自定义改动应放在这里，并从这里部署。
- 不要在生产服务器上做不可追溯的手工改动。线上状态应能从 Git 复现。

## 自定义改动规则

- 自定义改动要拆成小而聚焦的 commit。
- 用户私有行为的 commit message 优先使用 `local:` 前缀，例如 `local: persist upstream runtime events`。
- 独立定制项应拆成独立 commit，尤其是：
  - 日志和可观测性改动
  - NVIDIA cache / key affinity 改动
  - 默认配置调整
  - 部署环境专属行为
- 如果某个定制项后续可能调整，优先做成配置项或环境变量，不要硬编码在业务逻辑里。
- 永远不要提交 API key、token、密码、cookie、私钥、服务器凭据或完整敏感配置文件。

## 跟进主仓库更新

从官方仓库同步更新时，默认使用这个流程：

```bash
git fetch upstream
git switch main
git merge --ff-only upstream/<default-branch>

git switch local/custom
git rebase upstream/<default-branch>
git push --force-with-lease origin local/custom
```

如果主仓库默认分支不是 `main`，而是 `master` 或其它名称，应全程替换为对应分支名。

`--force-with-lease` 只允许在 rebase 后推送定制分支时使用。除非用户明确要求，不要 force push `main`。

开发机可按需开启冲突复用，让 Git 记住已解决过的冲突：

```bash
git config rerere.enabled true
```

## 部署规则

生产环境应从 `local/custom` 部署，或者从 `local/custom` 派生出的 tag / commit 部署。

推荐的服务器更新流程：

```bash
git fetch origin
git switch local/custom
git pull --ff-only origin local/custom
```

如果需要完全可复现的部署，使用指定 commit 或 tag，不要依赖移动中的分支名。

## 修改前检查规则

修改代码前，先检查当前分支、工作区状态和远端配置：

```bash
git status --short
git branch --show-current
git remote -v
```

如果当前不在 `local/custom`，不要自动移动或改写用户改动。当存在可能受影响的未提交改动时，切换分支前必须先询问用户。

<!-- PROJECT_KNOWLEDGE_BASE_START -->
## 项目知识库

- 共享知识库根目录：`/home/han/Obsidian/OpenCode-Knowledge`
- 当前项目知识目录：`/home/han/Obsidian/OpenCode-Knowledge/wiki/projects/nvidia-api-gateway`
- 跨项目共享知识目录：`/home/han/Obsidian/OpenCode-Knowledge/wiki/shared`
- 标准知识文件集：`README.md`、`overview.md`、`architecture.md`、`business-logic.md`、`api-reference.md`、`data-model.md`、`dev-standards.md`、`deployment.md`、`operations.md`、`testing.md`、`decisions.md`、`known-issues.md`、`glossary.md`、`security.md`、`ai-playbook.md`、`logs/YYYY-MM-DD.md`
- `logs/` 仅作过程记录，不作为主要上下文入口
- 读取知识：进入项目时先读共享规则，再读项目 `README.md` → `overview.md` → `architecture.md`，按任务补读对应稳定文件
- 记录知识：将长期有用信息写入对应稳定文件，`logs/` 只记当天过程；写完新文件必须在 `README.md` 补 wikilink
- 不记录敏感信息：API Key、token、密码、ENCRYPTION_KEY 等一律用 `<SECRET>` 占位
<!-- PROJECT_KNOWLEDGE_BASE_END -->
