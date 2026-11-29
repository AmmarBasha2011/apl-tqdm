"""مولّد تلقائياً — مكتبة tqdm لـ APL.

أشرطة التقدم.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية tqdm، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

TQDM_FUNCS = {
    "تقدم_اسينسيو_تارانج": "tqdm.asyncio.tarange",
    "تقدم_اسينسيو_تقدم_اسينسيو": "tqdm.asyncio.tqdm_asyncio",
    "تقدم_اسينسيو_تقدم_اسينسيو_اس_كومبليتيد": "tqdm.asyncio.tqdm_asyncio.as_completed",
    "تقدم_اسينسيو_تقدم_اسينسيو_جاثير": "tqdm.asyncio.tqdm_asyncio.gather",
    "تقدم_اسينسيو_تقدم_اسينسيو_سيند": "tqdm.asyncio.tqdm_asyncio.send",
    "تقدم_اوتو_ترانج": "tqdm.auto.trange",
    "تقدم_تقدم_نوتيبوك": "tqdm.tqdm_notebook",
    "تقدم_تك_تقدم_تك": "tqdm.tk.tqdm_tk",
    "تقدم_تك_تقدم_تك_أغلق": "tqdm.tk.tqdm_tk.close",
    "تقدم_تك_تقدم_تك_امسح": "tqdm.tk.tqdm_tk.clear",
    "تقدم_تك_تقدم_تك_ديسبلي": "tqdm.tk.tqdm_tk.display",
    "تقدم_تك_تقدم_تك_ريسيت": "tqdm.tk.tqdm_tk.reset",
    "تقدم_تك_تقدم_تك_ضبط_ديسكريبتيون": "tqdm.tk.tqdm_tk.set_description",
    "تقدم_تك_تقدم_تك_ضبط_ديسكريبتيون_نص": "tqdm.tk.tqdm_tk.set_description_str",
    "تقدم_تك_تقدم_تك_كانسيل": "tqdm.tk.tqdm_tk.cancel",
    "تقدم_تك_تكرانج": "tqdm.tk.ttkrange",
    "تقدم_تنرانج": "tqdm.tnrange",
    "تقدم_جوي_تجرانج": "tqdm.gui.tgrange",
    "تقدم_جوي_تقدم_جوي": "tqdm.gui.tqdm_gui",
    "تقدم_جوي_تقدم_جوي_أغلق": "tqdm.gui.tqdm_gui.close",
    "تقدم_جوي_تقدم_جوي_امسح": "tqdm.gui.tqdm_gui.clear",
    "تقدم_جوي_تقدم_جوي_ديسبلي": "tqdm.gui.tqdm_gui.display",
    "تقدم_داسك_تقدم_رد_نداء": "tqdm.dask.TqdmCallback",
    "تقدم_داسك_تقدم_رد_نداء_ديسبلي": "tqdm.dask.TqdmCallback.display",
    "تقدم_ريتش_ترانج": "tqdm.rich.trrange",
    "تقدم_ريتش_تقدم_ريتش": "tqdm.rich.tqdm_rich",
    "تقدم_ريتش_تقدم_ريتش_أغلق": "tqdm.rich.tqdm_rich.close",
    "تقدم_ريتش_تقدم_ريتش_امسح": "tqdm.rich.tqdm_rich.clear",
    "تقدم_ريتش_تقدم_ريتش_ديسبلي": "tqdm.rich.tqdm_rich.display",
    "تقدم_ريتش_تقدم_ريتش_ريسيت": "tqdm.rich.tqdm_rich.reset",
    "تقدم_ريتش_فراكتيون_كولومن": "tqdm.rich.FractionColumn",
    "تقدم_ريتش_فراكتيون_كولومن_ريندير": "tqdm.rich.FractionColumn.render",
    "تقدم_ريتش_معدل_كولومن": "tqdm.rich.RateColumn",
    "تقدم_ريتش_معدل_كولومن_ريندير": "tqdm.rich.RateColumn.render",
    "تقدم_ستد_EMA": "tqdm.std.EMA",
    "تقدم_ستد_TR_قفل": "tqdm.std.TRLock",
    "تقدم_ستد_بار": "tqdm.std.Bar",
    "تقدم_ستد_ترانج": "tqdm.std.trange",
    "تقدم_ستد_تقدم": "tqdm.std.tqdm",
    "تقدم_ستد_تقدم_أغلق": "tqdm.std.tqdm.close",
    "تقدم_ستد_تقدم_افتراضي_اكتب_قفل": "tqdm.std.TqdmDefaultWriteLock",
    "تقدم_ستد_تقدم_افتراضي_اكتب_قفل_إنشاء_ث_قفل": "tqdm.std.TqdmDefaultWriteLock.create_th_lock",
    "تقدم_ستد_تقدم_افتراضي_اكتب_قفل_إنشاء_مب_قفل": "tqdm.std.TqdmDefaultWriteLock.create_mp_lock",
    "تقدم_ستد_تقدم_افتراضي_اكتب_قفل_اكوير": "tqdm.std.TqdmDefaultWriteLock.acquire",
    "تقدم_ستد_تقدم_افتراضي_اكتب_قفل_ريليس": "tqdm.std.TqdmDefaultWriteLock.release",
    "تقدم_ستد_تقدم_اكتب": "tqdm.std.tqdm.write",
    "تقدم_ستد_تقدم_امسح": "tqdm.std.tqdm.clear",
    "تقدم_ستد_تقدم_بانداس": "tqdm.std.tqdm.pandas",
    "تقدم_ستد_تقدم_جلب_قفل": "tqdm.std.tqdm.get_lock",
    "تقدم_ستد_تقدم_حدّث": "tqdm.std.tqdm.update",
    "تقدم_ستد_تقدم_ديبريكاتيون_وارنينج": "tqdm.std.TqdmDeprecationWarning",
    "تقدم_ستد_تقدم_ديسبلي": "tqdm.std.tqdm.display",
    "تقدم_ستد_تقدم_ريسيت": "tqdm.std.tqdm.reset",
    "تقدم_ستد_تقدم_ريفريش": "tqdm.std.tqdm.refresh",
    "تقدم_ستد_تقدم_ستاتوس_برينتير": "tqdm.std.tqdm.status_printer",
    "تقدم_ستد_تقدم_ضبط_بوستفيكس": "tqdm.std.tqdm.set_postfix",
    "تقدم_ستد_تقدم_ضبط_بوستفيكس_نص": "tqdm.std.tqdm.set_postfix_str",
    "تقدم_ستد_تقدم_ضبط_ديسكريبتيون": "tqdm.std.tqdm.set_description",
    "تقدم_ستد_تقدم_ضبط_ديسكريبتيون_نص": "tqdm.std.tqdm.set_description_str",
    "تقدم_ستد_تقدم_ضبط_قفل": "tqdm.std.tqdm.set_lock",
    "تقدم_ستد_تقدم_فورمات_سيزيوف": "tqdm.std.tqdm.format_sizeof",
    "تقدم_ستد_تقدم_فورمات_ميتير": "tqdm.std.tqdm.format_meter",
    "تقدم_ستد_تقدم_فورمات_نوم": "tqdm.std.tqdm.format_num",
    "تقدم_ستد_تقدم_فورمات_ينتيرفال": "tqdm.std.tqdm.format_interval",
    "تقدم_ستد_تقدم_مفتاح_خطأ": "tqdm.std.TqdmKeyError",
    "تقدم_ستد_تقدم_موفيتو": "tqdm.std.tqdm.moveto",
    "تقدم_ستد_تقدم_مونيتور_وارنينج": "tqdm.std.TqdmMonitorWarning",
    "تقدم_ستد_تقدم_نوع_خطأ": "tqdm.std.TqdmTypeError",
    "تقدم_ستد_تقدم_وارنينج": "tqdm.std.TqdmWarning",
    "تقدم_ستد_تقدم_وراباتر": "tqdm.std.tqdm.wrapattr",
    "تقدم_ستد_تقدم_ونباوس": "tqdm.std.tqdm.unpause",
    "تقدم_ستد_تقدم_يكسبيريمينتال_وارنينج": "tqdm.std.TqdmExperimentalWarning",
    "تقدم_ستد_تقدم_يكستيرنال_اكتب_نمط": "tqdm.std.tqdm.external_write_mode",
    "تقدم_كلي_بوسيكس_بيب": "tqdm.cli.posix_pipe",
    "تقدم_كلي_كاست": "tqdm.cli.cast",
    "تقدم_كلي_مين": "tqdm.cli.main",
    "تقدم_كونتريب_بويلتين_يتيرابل": "tqdm.contrib.builtin_iterable",
    "تقدم_كونتريب_تزيب": "tqdm.contrib.tzip",
    "تقدم_كونتريب_تسجيل_تسجيل_ريديريكت_تقدم": "tqdm.contrib.logging.logging_redirect_tqdm",
    "تقدم_كونتريب_تسجيل_تقدم_تسجيل_ريديريكت": "tqdm.contrib.logging.tqdm_logging_redirect",
    "تقدم_كونتريب_تماب": "tqdm.contrib.tmap",
    "تقدم_كونتريب_تيليجرام_تجرانج": "tqdm.contrib.telegram.ttgrange",
    "تقدم_كونتريب_تيليجرام_تقدم_تيليجرام": "tqdm.contrib.telegram.tqdm_telegram",
    "تقدم_كونتريب_تيليجرام_تقدم_تيليجرام_أغلق": "tqdm.contrib.telegram.tqdm_telegram.close",
    "تقدم_كونتريب_تيليجرام_تقدم_تيليجرام_امسح": "tqdm.contrib.telegram.tqdm_telegram.clear",
    "تقدم_كونتريب_تيليجرام_تقدم_تيليجرام_ديسبلي": "tqdm.contrib.telegram.tqdm_telegram.display",
    "تقدم_كونتريب_تيليجرام_تيليجرام_IO": "tqdm.contrib.telegram.TelegramIO",
    "تقدم_كونتريب_تيليجرام_تيليجرام_IO_احذف": "tqdm.contrib.telegram.TelegramIO.delete",
    "تقدم_كونتريب_تيليجرام_تيليجرام_IO_اكتب": "tqdm.contrib.telegram.TelegramIO.write",
    "تقدم_كونتريب_تينوميرات": "tqdm.contrib.tenumerate",
    "تقدم_كونتريب_دومي_تقدم_ملف": "tqdm.contrib.DummyTqdmFile",
    "تقدم_كونتريب_دومي_تقدم_ملف_اكتب": "tqdm.contrib.DummyTqdmFile.write",
    "تقدم_كونتريب_ديسكورد_تدرانج": "tqdm.contrib.discord.tdrange",
    "تقدم_كونتريب_ديسكورد_تقدم_ديسكورد": "tqdm.contrib.discord.tqdm_discord",
    "تقدم_كونتريب_ديسكورد_تقدم_ديسكورد_أغلق": "tqdm.contrib.discord.tqdm_discord.close",
    "تقدم_كونتريب_ديسكورد_تقدم_ديسكورد_امسح": "tqdm.contrib.discord.tqdm_discord.clear",
    "تقدم_كونتريب_ديسكورد_تقدم_ديسكورد_ديسبلي": "tqdm.contrib.discord.tqdm_discord.display",
    "تقدم_كونتريب_ديسكورد_ديسكورد_IO": "tqdm.contrib.discord.DiscordIO",
    "تقدم_كونتريب_ديسكورد_ديسكورد_IO_احذف": "tqdm.contrib.discord.DiscordIO.delete",
    "تقدم_كونتريب_ديسكورد_ديسكورد_IO_اكتب": "tqdm.contrib.discord.DiscordIO.write",
    "تقدم_كونتريب_كونكورينت_بروسيس_طبّق": "tqdm.contrib.concurrent.process_map",
    "تقدم_كونتريب_كونكورينت_ثريد_طبّق": "tqdm.contrib.concurrent.thread_map",
    "تقدم_كونتريب_كونكورينت_ينتيربريتير_طبّق": "tqdm.contrib.concurrent.interpreter_map",
    "تقدم_كونتريب_كونكورينت_ينسور_قفل": "tqdm.contrib.concurrent.ensure_lock",
    "تقدم_كونتريب_وتيلس_وركير_مونو_وركير": "tqdm.contrib.utils_worker.MonoWorker",
    "تقدم_كونتريب_وتيلس_وركير_مونو_وركير_سوبميت": "tqdm.contrib.utils_worker.MonoWorker.submit",
    "تقدم_كونتريب_يتيرتولس_باتشيد": "tqdm.contrib.itertools.batched",
    "تقدم_كونتريب_يتيرتولس_تباديل": "tqdm.contrib.itertools.permutations",
    "تقدم_كونتريب_يتيرتولس_توافيق": "tqdm.contrib.itertools.combinations",
    "تقدم_كونتريب_يتيرتولس_توافيق_ويث_ريبلاسيمينت": "tqdm.contrib.itertools.combinations_with_replacement",
    "تقدم_كونتريب_يتيرتولس_سلسلة": "tqdm.contrib.itertools.chain",
    "تقدم_كونتريب_يتيرتولس_ضرب": "tqdm.contrib.itertools.product",
    "تقدم_نوتيبوك_تقدم_H_بوكس": "tqdm.notebook.TqdmHBox",
    "تقدم_نوتيبوك_تقدم_نوتيبوك": "tqdm.notebook.tqdm_notebook",
    "تقدم_نوتيبوك_تقدم_نوتيبوك_أغلق": "tqdm.notebook.tqdm_notebook.close",
    "تقدم_نوتيبوك_تقدم_نوتيبوك_امسح": "tqdm.notebook.tqdm_notebook.clear",
    "تقدم_نوتيبوك_تقدم_نوتيبوك_حدّث": "tqdm.notebook.tqdm_notebook.update",
    "تقدم_نوتيبوك_تقدم_نوتيبوك_ديسبلي": "tqdm.notebook.tqdm_notebook.display",
    "تقدم_نوتيبوك_تقدم_نوتيبوك_ريسيت": "tqdm.notebook.tqdm_notebook.reset",
    "تقدم_نوتيبوك_تقدم_نوتيبوك_ستاتوس_برينتير": "tqdm.notebook.tqdm_notebook.status_printer",
    "تقدم_نوتيبوك_تنرانج": "tqdm.notebook.tnrange",
    "تقدم_وتيلس_ديسابل_عند_اكتب_خطأ": "tqdm.utils.DisableOnWriteError",
    "تقدم_وتيلس_ديسابل_عند_اكتب_خطأ_ديسابل_عند_استثناء": "tqdm.utils.DisableOnWriteError.disable_on_exception",
    "تقدم_وتيلس_ديسب_تريم": "tqdm.utils.disp_trim",
    "تقدم_وتيلس_ديسب_طول": "tqdm.utils.disp_len",
    "تقدم_وتيلس_رد_نداء_IO_غلاف": "tqdm.utils.CallbackIOWrapper",
    "تقدم_وتيلس_سيمبل_نص_IO_غلاف": "tqdm.utils.SimpleTextIOWrapper",
    "تقدم_وتيلس_سيمبل_نص_IO_غلاف_اكتب": "tqdm.utils.SimpleTextIOWrapper.write",
    "تقدم_وتيلس_فورمات_ريبلاك": "tqdm.utils.FormatReplace",
    "تقدم_وتيلس_كومبارابل": "tqdm.utils.Comparable",
    "تقدم_وتيلس_وبجيكت_غلاف": "tqdm.utils.ObjectWrapper",
    "تقدم_وتيلس_وبجيكت_غلاف_غلاف_جيتاتر": "tqdm.utils.ObjectWrapper.wrapper_getattr",
    "تقدم_وتيلس_وبجيكت_غلاف_غلاف_سيتاتر": "tqdm.utils.ObjectWrapper.wrapper_setattr",
    "تقدم_وتيلس_ينفوراب": "tqdm.utils.envwrap",
}

TQDM_CONSTS = {
    "تقدم_ستد_بار_ASCII": "tqdm.std.Bar.ASCII",
    "تقدم_ستد_بار_BLANK": "tqdm.std.Bar.BLANK",
    "تقدم_ستد_بار_UTF": "tqdm.std.Bar.UTF",
    "تقدم_ستد_بار_كولاور_RESET": "tqdm.std.Bar.COLOUR_RESET",
    "تقدم_ستد_بار_كولاور_RGB": "tqdm.std.Bar.COLOUR_RGB",
    "تقدم_كلي_CLI_EXTRA_DOC": "tqdm.cli.CLI_EXTRA_DOC",
    "تقدم_كونتريب_تيليجرام_تيليجرام_IO_API": "tqdm.contrib.telegram.TelegramIO.API",
    "تقدم_كونتريب_ديسكورد_ديسكورد_IO_API": "tqdm.contrib.discord.DiscordIO.API",
    "تقدم_كونتريب_ديسكورد_ديسكورد_IO_UA": "tqdm.contrib.discord.DiscordIO.UA",
    "تقدم_نوتيبوك_IPY": "tqdm.notebook.IPY",
    "تقدم_نوتيبوك_WARN_نويبيو": "tqdm.notebook.WARN_NOIPYW",
    "تقدم_وتيلس_CUR_OS": "tqdm.utils.CUR_OS",
    "تقدم_وتيلس_IS_NIX": "tqdm.utils.IS_NIX",
    "تقدم_وتيلس_IS_WIN": "tqdm.utils.IS_WIN",
}

IMPORT_MODULES = ['tqdm', 'tqdm.asyncio', 'tqdm.auto', 'tqdm.cli', 'tqdm.contrib', 'tqdm.contrib.concurrent', 'tqdm.contrib.discord', 'tqdm.contrib.itertools', 'tqdm.contrib.logging', 'tqdm.contrib.telegram', 'tqdm.contrib.utils_worker', 'tqdm.dask', 'tqdm.gui', 'tqdm.notebook', 'tqdm.rich', 'tqdm.std', 'tqdm.tk', 'tqdm.utils']
IMPORT_CHECK = r"(?<![\w.])(?:tqdm)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

TQDM_HELP = [
    "# tqdm - أشرطة التقدم",
]

_TQDM_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _tqdm_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in TQDM_CONSTS:
        return TQDM_CONSTS[word]
    if word in TQDM_FUNCS:
        return TQDM_FUNCS[word] + (open_paren or "")
    return match.group(0)


def TQDM_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _TQDM_TOKEN.sub(_tqdm_replace, text)
