# data-book 项目长期笔记

《数据平台建设实战》卷一（离线 Batch）——券商案例、开源自建栈、四层架构。

## 结构约定

- `book/part0~part7/*.md`：30 章，文件名 `NN-标题.md`；`book/appendix/*.md`：附录 A~G
- `design/00-设计方案.md`：总纲 + 文末「首版对账」
- `assets/svg/*.svg`：手写内联 SVG（`(fig:name)` 引用）；`assets/svg/{cover,poster}.svg` 为封面与海报
- `assets/print/`：封面海报的 HTML 包装 + 2480 宽 PNG + PDF
- `dist/`：构建产物（37 html + 37 pdf + index.html），**已入库**

## 构建与发布

```sh
sh tools/build.sh          # 全部 md → html → pdf
sh tools/build.sh 14       # 只构建文件名含 14 的章
python3 tools/site.py      # 生成 dist/index.html（字数/图/表现场复算）
sh tools/deploy.sh build   # 构建 + 首页 + rsync 到 kimmking.cn/data-book 并校验
sh tools/preview-svg.sh <name> 916 440   # 单张 SVG 渲染 PNG，核对文字溢出
```

## 线上

- https://kimmking.cn/data-book/ （目录页）
- 服务器路径 `/root/public/data-book/`，nginx `location /data-book/`（root /root/public, no-cache）
- 个人首页 `kimmking.cn` 作品区有入口卡（/root/public/home/index.html）

## 口径（必须一致）

- 计字 = 汉字数 + 英文词数，剔除代码块与空白；正文 9.66 万计字
- 图 = 正文 `(fig:…)` 引用数（22 张）；代码段 = 三反引号对数（356 段）
- 工具数 42（第 3、4 章、附录 A、设计方案四处一致）
- 版本号 `20261214-v1`，作者 `kimmking`；封面海报都带

## 教训

- 整幅 SVG 渲染要自建 HTML 包装（preview-svg.sh 的 900px div 会裁掉 1240 宽画布）
- SVG 文字溢出/重叠只能靠渲染后看图发现，写完就截
- macOS 自带 rsync 2.6.9 不支持 `--info=stats2`，用 `--stats`
