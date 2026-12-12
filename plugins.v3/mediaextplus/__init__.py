from typing import Any, Dict, List, Tuple

from app.sdk.config import settings
from app.sdk.logging import logger
try:
    from app.sdk.plugin import _PluginBase
except ModuleNotFoundError as err:
    if err.name != "app.sdk.plugin":
        raise
    # MP 3.0.0 尚未提供新 SDK 基类入口，沿用该版本公开的入口。
    from app.plugins import _PluginBase



class MediaExtPlus(_PluginBase):
    # 插件名称
    plugin_name = "自定义媒体扩展名"
    # 插件描述
    plugin_desc = "把 cas 等自定义扩展名追加进 MoviePilot 的媒体文件扩展名白名单，让整理、识别、刮削能处理这些格式（如天翼云盘秒传文件 .cas）。"
    # 插件图标
    plugin_icon = "189drive_A.png"
    # 插件版本
    plugin_version = "3.0.1"
    # 插件作者
    plugin_author = "shanhai2333"
    # 作者主页
    author_url = "https://github.com/shanhai2333"
    # 插件配置项ID前缀
    plugin_config_prefix = "mediaextplus_"
    # 加载顺序
    plugin_order = 30
    # 可使用的用户级别
    auth_level = 1

    # 日志前缀
    LOG_TAG = "[自定义媒体扩展名]"

    # 私有属性
    _enabled: bool = False
    _exts: str = "cas"

    def init_plugin(self, config: dict = None):
        if config:
            self._enabled = config.get("enabled")
            self._exts = config.get("exts") if config.get("exts") is not None else "cas"

        # 先撤掉上一次注入的，再按当前配置重新注入，避免改了配置后残留
        # （用 save_data 持久化，插件实例被重建后也还原得回来）
        removed = False
        for ext in self.get_data("injected") or []:
            if ext in settings.RMT_MEDIAEXT:
                settings.RMT_MEDIAEXT.remove(ext)
                removed = True

        if not self._enabled:
            self.save_data("injected", [])
            if removed:
                self.__refresh_transfer_chain()
            logger.info(f"{self.LOG_TAG}未启用，不修改媒体文件扩展名")
            return

        exts = self.__parse_exts(self._exts)
        if not exts:
            self.save_data("injected", [])
            if removed:
                self.__refresh_transfer_chain()
            logger.warning(f"{self.LOG_TAG}未配置有效扩展名，不修改媒体文件扩展名")
            return

        # settings 是模块级单例，识别/刮削等实时读取的地方立刻生效
        added = []
        for ext in exts:
            if ext not in settings.RMT_MEDIAEXT:
                settings.RMT_MEDIAEXT.append(ext)
                added.append(ext)
        self.save_data("injected", added)

        logger.info(
            f"{self.LOG_TAG}媒体文件扩展名已生效，本次新增：{','.join(added) if added else '无'}，"
            f"当前共 {len(settings.RMT_MEDIAEXT)} 个"
        )

        # 整理链在实例化时把扩展名快照进 _media_exts，只会在 RMT_MEDIAEXT 配置变更
        # 事件里重读；插件直接改 settings 触发不了那个事件，必须自己叫它重读一次，
        # 否则要重启 MoviePilot 才生效
        self.__refresh_transfer_chain()

    def __refresh_transfer_chain(self):
        """
        让已在运行的整理链重新读取媒体扩展名
        """
        chain = self.__get_transfer_chain()
        if chain is None:
            # 启动早期插件先于整理链加载，稍后创建时会直接读到新白名单
            return
        try:
            refresh = getattr(chain, "_refresh_file_extensions", None)
            if callable(refresh):
                refresh()
            else:
                chain.on_config_changed()
            logger.info(f"{self.LOG_TAG}已让整理链重新读取媒体扩展名")
        except Exception as err:
            logger.warning(f"{self.LOG_TAG}刷新整理链失败，可能需要重启 MoviePilot：{err}")

    @staticmethod
    def __get_transfer_chain():
        """
        取已存在的整理链实例（不新建），拿不到时返回 None
        """
        try:
            from app.chain.transfer import TransferChain
        except Exception:
            return None
        getter = getattr(TransferChain, "get_existing_instance", None)
        if not callable(getter):
            return None
        try:
            return getter()
        except Exception:
            return None

    def get_state(self) -> bool:
        return self._enabled

    def get_api(self) -> List[Dict[str, Any]]:
        """
        本插件不对外提供 HTTP 接口
        """
        return []

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        return [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "enabled", "label": "启用插件"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 8},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "exts",
                                            "label": "追加的扩展名",
                                            "placeholder": "cas",
                                            "hint": "多个用逗号分隔，带不带点都行",
                                            "persistent-hint": True,
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VAlert",
                                        "props": {
                                            "type": "info",
                                            "variant": "tonal",
                                            "text": "MoviePilot 判断「哪些文件算媒体文件」只看扩展名白名单"
                                                    "（settings.RMT_MEDIAEXT，默认 18 个，含 .strm、不含 .cas），"
                                                    "全程不读文件内容 —— .strm 能被整理，只是因为它在这个白名单里。"
                                                    "本插件把这里配置的扩展名追加进该白名单，保存即生效。",
                                        },
                                    }
                                ],
                            }
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VAlert",
                                        "props": {
                                            "type": "warning",
                                            "variant": "tonal",
                                            "text": "注意：这只解决「MP 能识别并整理」，不解决「媒体服务器能播放」。"
                                                    ".strm 能播是因为文件里写的是播放链接，而 .cas 里是秒传指纹"
                                                    "（Base64 编码的 JSON：name/size/md5/sliceMd5），"
                                                    "Emby/Jellyfin 读不出可播地址。",
                                        },
                                    }
                                ],
                            }
                        ],
                    },
                ],
            }
        ], {
            "enabled": False,
            "exts": "cas",
        }

    def get_page(self) -> List[dict]:
        """
        详情页：显示当前 MP 实际生效的媒体文件扩展名
        """
        current = list(settings.RMT_MEDIAEXT)
        injected = self.get_data("injected") or []
        chain = self.__get_transfer_chain()
        if chain is None:
            chain_text = "整理链尚未创建（启动阶段正常现象，创建时会直接读到上面的白名单）"
            chain_type = "info"
        else:
            chain_exts = list(getattr(chain, "_media_exts", []) or [])
            missing = [ext for ext in injected if ext not in chain_exts]
            if missing:
                chain_text = (
                    f"整理链当前识别 {len(chain_exts)} 个扩展名，"
                    f"但缺少：{'、'.join(missing)} —— 请重启 MoviePilot 后再试"
                )
                chain_type = "warning"
            else:
                chain_text = f"整理链当前识别 {len(chain_exts)} 个扩展名，已包含本插件注入的扩展名"
                chain_type = "success"
        return [
            {
                "component": "VRow",
                "content": [
                    {
                        "component": "VCol",
                        "props": {"cols": 12},
                        "content": [
                            {
                                "component": "VAlert",
                                "props": {
                                    "type": "success" if injected else "info",
                                    "variant": "tonal",
                                    "text": f"本插件注入：{'、'.join(injected) if injected else '无'}",
                                },
                            }
                        ],
                    },
                    {
                        "component": "VCol",
                        "props": {"cols": 12},
                        "content": [
                            {
                                "component": "VAlert",
                                "props": {
                                    "type": chain_type,
                                    "variant": "tonal",
                                    "text": chain_text,
                                },
                            }
                        ],
                    },
                    {
                        "component": "VCol",
                        "props": {"cols": 12},
                        "content": [
                            {
                                "component": "VAlert",
                                "props": {
                                    "type": "info",
                                    "variant": "tonal",
                                    "text": f"MP 当前生效的媒体文件扩展名共 {len(current)} 个："
                                            f"{'、'.join(current)}",
                                },
                            }
                        ],
                    },
                ],
            }
        ]

    def get_service(self) -> List[Dict[str, Any]]:
        """
        纯配置型插件，不需要定时任务
        """
        return []

    def stop_service(self):
        """
        停用时把注入的扩展名撤掉，恢复 MP 原样
        """
        for ext in self.get_data("injected") or []:
            if ext in settings.RMT_MEDIAEXT:
                settings.RMT_MEDIAEXT.remove(ext)
        self.save_data("injected", [])
        self.__refresh_transfer_chain()
        logger.info(f"{self.LOG_TAG}插件已停用，媒体文件扩展名已还原")

    @staticmethod
    def __parse_exts(raw) -> List[str]:
        """
        解析扩展名配置：支持中英文逗号/顿号分隔、可不带点、去重
        """
        exts: List[str] = []
        text = str(raw or "").replace("，", ",").replace("、", ",")
        for part in text.split(","):
            ext = part.strip().lower()
            if not ext:
                continue
            if not ext.startswith("."):
                ext = f".{ext}"
            if ext not in exts:
                exts.append(ext)
        return exts
