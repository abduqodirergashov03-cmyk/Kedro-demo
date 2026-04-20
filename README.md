"""
Kedro yordamida katta ma'lumotlar loyihalarini tashkil qilish va boshqarish.
 
Mustaqil ish: ERGASHOV ABDUQODIR ABDUXALIL O'G'LI, 964-21 guruh.
Fan: Katta ma'lumotlarni qayta ishlash texnologiyalari va vositalari.
 
Ushbu terminal ilova Kedro freymworkining asosiy tushunchalarini —
Data Catalog, Node, Pipeline, DAG (Directed Acyclic Graph), Hooks,
Parameters, Versioning va Pipeline Slicing — soddalashtirilgan
ko'rinishda namoyish etadi.
 
Ilova Kedro paketisiz, faqat Python standart kutubxonasi yordamida
ishlaydi. Bu ilovani har qanday muhitda darhol ishga tushirishga
imkon beradi.
 
Ishga tushirish:
    python3 kedro_demo.py
"""
 
from __future__ import annotations
 
import csv
import io
import json
import os
import random
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable
 
 
# =====================================================================
# Konsol bezagi
# =====================================================================
 
 
class Rang:
    RESET = "\033[0m"
    QALIN = "\033[1m"
    KULRANG = "\033[90m"
    QIZIL = "\033[91m"
    YASHIL = "\033[92m"
    SARIQ = "\033[93m"
    KO_K = "\033[94m"
    BINAFSHA = "\033[95m"
    HAVO_RANG = "\033[96m"
 
 
def boshliq(matn: str) -> None:
    chiziq = "═" * (len(matn) + 4)
    print(f"\n{Rang.HAVO_RANG}{chiziq}{Rang.RESET}")
    print(f"{Rang.HAVO_RANG}║ {Rang.QALIN}{matn}{Rang.RESET}{Rang.HAVO_RANG} ║{Rang.RESET}")
    print(f"{Rang.HAVO_RANG}{chiziq}{Rang.RESET}")
 
 
def muvaffaqiyat(matn: str) -> None:
    print(f"{Rang.YASHIL}✓  {matn}{Rang.RESET}")
 
 
def xato(matn: str) -> None:
    print(f"{Rang.QIZIL}✗  {matn}{Rang.RESET}")
 
 
def ogohlantirish(matn: str) -> None:
    print(f"{Rang.SARIQ}⚠  {matn}{Rang.RESET}")
 
 
def ma_lumot(matn: str) -> None:
    print(f"{Rang.KO_K}ℹ  {matn}{Rang.RESET}")
 
 
# =====================================================================
# Data Catalog — barcha ma'lumotlarning yagona reyestri
# =====================================================================
 
 
@dataclass
class DatasetSchema:
    """Catalog'dagi bitta dataset haqida metadata."""
 
    nomi: str
    turi: str          # csv, json, memory, parquet (bu yerda csv/json/memory)
    yo_l: str | None
    versiya: str = "v1"
    yaratilgan: str = field(default_factory=lambda: datetime.now().isoformat(timespec="seconds"))
 
 
class DataCatalog:
    """
    Kedro'ning DataCatalog'iga o'xshash, ma'lumotlarni nomi bo'yicha
    saqlaydi va o'qiydi. Bu sinf sodda bo'lsa-da, asosiy g'oyani
    to'liq aks ettiradi: kod ma'lumotning qayerda saqlanishini emas,
    faqat uning nomini biladi.
    """
 
    def __init__(self, ildiz: Path) -> None:
        self.ildiz = ildiz
        self.ildiz.mkdir(parents=True, exist_ok=True)
        self._sxemalar: dict[str, DatasetSchema] = {}
        self._xotira: dict[str, Any] = {}
 
    def ro_yxatdan_otkazish(
        self,
        nomi: str,
        turi: str = "memory",
        yo_l: str | None = None,
    ) -> None:
        if yo_l is None and turi != "memory":
            yo_l = str(self.ildiz / f"{nomi}.{turi}")
        self._sxemalar[nomi] = DatasetSchema(nomi=nomi, turi=turi, yo_l=yo_l)
 
    def mavjudmi(self, nomi: str) -> bool:
        return nomi in self._sxemalar
 
    def royhat(self) -> list[DatasetSchema]:
        return list(self._sxemalar.values())
 
    def saqlash(self, nomi: str, qiymat: Any) -> None:
        if nomi not in self._sxemalar:
            self.ro_yxatdan_otkazish(nomi, "memory")
        sxema = self._sxemalar[nomi]
        sxema.yaratilgan = datetime.now().isoformat(timespec="seconds")
        if sxema.turi == "memory" or sxema.yo_l is None:
            self._xotira[nomi] = qiymat
        elif sxema.turi == "json":
            Path(sxema.yo_l).write_text(
                json.dumps(qiymat, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
        elif sxema.turi == "csv":
            self._csv_yozish(sxema.yo_l, qiymat)
        else:
            raise ValueError(f"Noma'lum dataset turi: {sxema.turi}")
 
    def yuklash(self, nomi: str) -> Any:
        if nomi not in self._sxemalar:
            raise KeyError(f"Catalog'da '{nomi}' yo'q.")
        sxema = self._sxemalar[nomi]
        if sxema.turi == "memory" or sxema.yo_l is None:
            if nomi not in self._xotira:
                raise KeyError(f"'{nomi}' xotirada yo'q — avval saqlang.")
            return self._xotira[nomi]
        if sxema.turi == "json":
            return json.loads(Path(sxema.yo_l).read_text(encoding="utf-8"))
        if sxema.turi == "csv":
            return self._csv_oqish(sxema.yo_l)
        raise ValueError(f"Noma'lum dataset turi: {sxema.turi}")
 
    @staticmethod
    def _csv_yozish(yo_l: str, qatorlar: list[dict]) -> None:
        if not qatorlar:
            Path(yo_l).write_text("", encoding="utf-8")
            return
        bufer = io.StringIO()
        ustunlar = list(qatorlar[0].keys())
        yozuvchi = csv.DictWriter(bufer, fieldnames=ustunlar)
        yozuvchi.writeheader()
        for q in qatorlar:
            yozuvchi.writerow(q)
        Path(yo_l).write_text(bufer.getvalue(), encoding="utf-8")
 
    @staticmethod
    def _csv_oqish(yo_l: str) -> list[dict]:
        if not Path(yo_l).exists():
            return []
        with open(yo_l, encoding="utf-8") as f:
            return list(csv.DictReader(f))
 
 
# =====================================================================
# Node va Pipeline
# =====================================================================
 
 
@dataclass
class Node:
    """
    Pipeline'dagi bitta hisoblash bosqichi.
    Inputs — catalogdagi dataset nomlari ro'yxati.
    Outputs — natija saqlanadigan dataset nomlari ro'yxati.
    Func — sof Python funksiyasi (input larni argument sifatida oladi).
    """
 
    nomi: str
    func: Callable
    inputs: list[str]
    outputs: list[str]
    izoh: str = ""
 
    def bajarish(self, catalog: DataCatalog, parametrlar: dict[str, Any]) -> None:
        kirishlar = []
        for nomi in self.inputs:
            if nomi.startswith("params:"):
                kalit = nomi.split(":", 1)[1]
                kirishlar.append(parametrlar.get(kalit))
            else:
                kirishlar.append(catalog.yuklash(nomi))
        boshlanish = time.time()
        natija = self.func(*kirishlar)
        davomiyligi = time.time() - boshlanish
        if not isinstance(natija, tuple):
            natija = (natija,)
        if len(natija) != len(self.outputs):
            raise ValueError(
                f"Node '{self.nomi}': output soni mos kelmadi — "
                f"kutilgan {len(self.outputs)}, qaytdi {len(natija)}"
            )
        for nomi, qiymat in zip(self.outputs, natija):
            catalog.saqlash(nomi, qiymat)
        muvaffaqiyat(
            f"  ✓ {self.nomi:<25} ({davomiyligi*1000:.0f} ms) "
            f"→ {', '.join(self.outputs)}"
        )
 
 
class Pipeline:
    """
    Node'lar to'plamini DAG sifatida tartiblaydi va bajaradi.
    Topological sort orqali bog'liqliklarni hisobga oladi.
    """
 
    def __init__(self, nomi: str, nodelar: list[Node]) -> None:
        self.nomi = nomi
        self.nodelar = nodelar
 
    def topological_tartib(self) -> list[Node]:
        ishlab_chiqaruvchi: dict[str, str] = {}
        for n in self.nodelar:
            for o in n.outputs:
                ishlab_chiqaruvchi[o] = n.nomi
 
        bog_liqliklar: dict[str, set[str]] = {n.nomi: set() for n in self.nodelar}
        for n in self.nodelar:
            for inp in n.inputs:
                if inp.startswith("params:"):
                    continue
                if inp in ishlab_chiqaruvchi and ishlab_chiqaruvchi[inp] != n.nomi:
                    bog_liqliklar[n.nomi].add(ishlab_chiqaruvchi[inp])
 
        natija: list[Node] = []
        bajarilgan: set[str] = set()
        node_nomi_bilan = {n.nomi: n for n in self.nodelar}
        while len(natija) < len(self.nodelar):
            qoshildi = False
            for n in self.nodelar:
                if n.nomi in bajarilgan:
                    continue
                if bog_liqliklar[n.nomi].issubset(bajarilgan):
                    natija.append(n)
                    bajarilgan.add(n.nomi)
                    qoshildi = True
            if not qoshildi:
                qolgan = [n.nomi for n in self.nodelar if n.nomi not in bajarilgan]
                raise RuntimeError(
                    f"DAG'da tsikl mavjud yoki bog'liqlik buzilgan: {qolgan}"
                )
        return natija
 
    def kesish(self, _dan: str | None = None, _gacha: str | None = None) -> "Pipeline":
        """Pipeline slicing: ma'lum bosqichdan boshlab yoki tugatib bajarish."""
        tartib = self.topological_tartib()
        nomlar = [n.nomi for n in tartib]
        boshlanish = nomlar.index(_dan) if _dan else 0
        tugash = nomlar.index(_gacha) + 1 if _gacha else len(nomlar)
        kesilgan = tartib[boshlanish:tugash]
        return Pipeline(f"{self.nomi}::kesilgan", kesilgan)
 
    def bajarish(self, catalog: DataCatalog, parametrlar: dict[str, Any]) -> None:
        boshliq(f"PIPELINE: {self.nomi}")
        ma_lumot(f"DAG tartibi: {' → '.join(n.nomi for n in self.topological_tartib())}")
        print()
        boshlanish = time.time()
        for n in self.topological_tartib():
            n.bajarish(catalog, parametrlar)
        davomiyligi = time.time() - boshlanish
        print()
        muvaffaqiyat(f"Pipeline yakunlandi ({davomiyligi*1000:.0f} ms).")
 
 
# =====================================================================
# Domain funksiyalari — mavhum sotuvchi-mahsulot tahlili
# =====================================================================
 
 
def xom_malumot_yaratish(soni: int) -> list[dict]:
    """Sun'iy xom CRM ma'lumotlarini yaratadi."""
    mahsulotlar = ["Telefon", "Noutbuk", "Quloqchin", "Klaviatura",
                   "Sichqoncha", "Monitor", "Smartwatch", "Printer"]
    shaharlar = ["Toshkent", "Samarqand", "Buxoro", "Andijon", "Namangan", "Farg'ona"]
    natija = []
    for i in range(soni):
        natija.append({
            "id": f"T{1000 + i}",
            "mahsulot": random.choice(mahsulotlar),
            "shahar": random.choice(shaharlar),
            "narx": str(random.randint(50_000, 15_000_000)),
            "soni": str(random.randint(1, 25)),
            "sana": f"2026-{random.randint(1,4):02d}-{random.randint(1,28):02d}",
        })
    return natija
 
 
def malumotni_tozalash(xom: list[dict]) -> list[dict]:
    """NULL'larni olib tashlaydi va raqamli ustunlarni konvertatsiya qiladi."""
    tozalandi = []
    for q in xom:
        if not q.get("mahsulot") or not q.get("shahar"):
            continue
        try:
            yangi = {**q,
                     "narx": int(q["narx"]),
                     "soni": int(q["soni"]),
                     "summa": int(q["narx"]) * int(q["soni"])}
            tozalandi.append(yangi)
        except (ValueError, KeyError):
            continue
    return tozalandi
 
 
def shahar_boyicha_jamlash(toza: list[dict]) -> list[dict]:
    """Shahar bo'yicha umumiy savdo summasini hisoblaydi."""
    jamlangan: dict[str, dict] = {}
    for q in toza:
        sh = q["shahar"]
        if sh not in jamlangan:
            jamlangan[sh] = {"shahar": sh, "tranzaksiyalar": 0, "umumiy_summa": 0}
        jamlangan[sh]["tranzaksiyalar"] += 1
        jamlangan[sh]["umumiy_summa"] += q["summa"]
    natija = sorted(jamlangan.values(), key=lambda x: -x["umumiy_summa"])
    return natija
 
 
def mahsulot_boyicha_jamlash(toza: list[dict]) -> list[dict]:
    """Mahsulot bo'yicha umumiy soni va daromadni hisoblaydi."""
    jamlangan: dict[str, dict] = {}
    for q in toza:
        m = q["mahsulot"]
        if m not in jamlangan:
            jamlangan[m] = {"mahsulot": m, "umumiy_soni": 0, "daromad": 0}
        jamlangan[m]["umumiy_soni"] += q["soni"]
        jamlangan[m]["daromad"] += q["summa"]
    natija = sorted(jamlangan.values(), key=lambda x: -x["daromad"])
    return natija
 
 
def yakuniy_hisobot(shahar_natija: list[dict],
                    mahsulot_natija: list[dict],
                    foydalanuvchi: str) -> dict:
    """Yakuniy hisobotni tayyorlaydi."""
    umumiy_summa = sum(s["umumiy_summa"] for s in shahar_natija)
    eng_yaxshi_shahar = shahar_natija[0]["shahar"] if shahar_natija else "—"
    eng_yaxshi_mahsulot = mahsulot_natija[0]["mahsulot"] if mahsulot_natija else "—"
    return {
        "tayyorladi": foydalanuvchi,
        "vaqt": datetime.now().isoformat(timespec="seconds"),
        "umumiy_savdo_summasi": umumiy_summa,
        "eng_yaxshi_shahar": eng_yaxshi_shahar,
        "eng_daromadli_mahsulot": eng_yaxshi_mahsulot,
        "shahar_jadvali": shahar_natija,
        "mahsulot_jadvali": mahsulot_natija,
    }
 
 
# =====================================================================
# Pipeline ro'yxati
# =====================================================================
 
 
def data_processing_pipeline() -> Pipeline:
    return Pipeline("data_processing", [
        Node(
            nomi="xom_malumot_yaratish",
            func=xom_malumot_yaratish,
            inputs=["params:yozuvlar_soni"],
            outputs=["xom_savdo"],
            izoh="Tasodifiy CRM tranzaksiyalarini yaratadi",
        ),
        Node(
            nomi="malumotni_tozalash",
            func=malumotni_tozalash,
            inputs=["xom_savdo"],
            outputs=["toza_savdo"],
            izoh="NULL'larni olib tashlaydi, raqamli ustunlarni cast qiladi",
        ),
    ])
 
 
def reporting_pipeline() -> Pipeline:
    return Pipeline("reporting", [
        Node(
            nomi="shahar_boyicha_jamlash",
            func=shahar_boyicha_jamlash,
            inputs=["toza_savdo"],
            outputs=["shahar_hisoboti"],
            izoh="Shaharlar bo'yicha jamlanma",
        ),
        Node(
            nomi="mahsulot_boyicha_jamlash",
            func=mahsulot_boyicha_jamlash,
            inputs=["toza_savdo"],
            outputs=["mahsulot_hisoboti"],
            izoh="Mahsulotlar bo'yicha jamlanma",
        ),
        Node(
            nomi="yakuniy_hisobot",
            func=yakuniy_hisobot,
            inputs=["shahar_hisoboti", "mahsulot_hisoboti", "params:tayyorladi"],
            outputs=["yakuniy"],
            izoh="Yakuniy yagona hisobot",
        ),
    ])
 
 
def to_liq_pipeline() -> Pipeline:
    nodelar = data_processing_pipeline().nodelar + reporting_pipeline().nodelar
    return Pipeline("to_liq", nodelar)
 
 
# =====================================================================
# Loyiha (KedroProject analogi)
# =====================================================================
 
 
class Loyiha:
    def __init__(self) -> None:
        self.ildiz = Path("./kedro_loyiha_data")
        self.catalog = DataCatalog(self.ildiz)
        self._catalogni_tayyorlash()
        self.parametrlar: dict[str, Any] = {
            "yozuvlar_soni": 200,
            "tayyorladi": "Ergashov Abduqodir, 964-21",
        }
        self.pipelinelar: dict[str, Pipeline] = {
            "data_processing": data_processing_pipeline(),
            "reporting": reporting_pipeline(),
            "to_liq": to_liq_pipeline(),
        }
 
    def _catalogni_tayyorlash(self) -> None:
        self.catalog.ro_yxatdan_otkazish("xom_savdo", turi="csv")
        self.catalog.ro_yxatdan_otkazish("toza_savdo", turi="json")
        self.catalog.ro_yxatdan_otkazish("shahar_hisoboti", turi="json")
        self.catalog.ro_yxatdan_otkazish("mahsulot_hisoboti", turi="json")
        self.catalog.ro_yxatdan_otkazish("yakuniy", turi="json")
 
 
# =====================================================================
# UI funksiyalari
# =====================================================================
 
 
def catalog_korsatish(loyiha: Loyiha) -> None:
    boshliq("DATA CATALOG")
    print(f"  Ildiz papka: {loyiha.ildiz.absolute()}")
    print()
    print(f"  {'Nomi':<22}{'Turi':<10}{'Versiya':<10}{'Yangilangan'}")
    print(f"  {Rang.KULRANG}{'─'*70}{Rang.RESET}")
    for s in loyiha.catalog.royhat():
        print(f"  {s.nomi:<22}{s.turi:<10}{s.versiya:<10}{s.yaratilgan}")
 
 
def parametrlarni_korsatish(loyiha: Loyiha) -> None:
    boshliq("PARAMETERS")
    for k, v in loyiha.parametrlar.items():
        print(f"  {k:<24} = {v}")
 
 
def pipelinelarni_korsatish(loyiha: Loyiha) -> None:
    boshliq("PIPELINES (DAG vizualizatsiya)")
    for nomi, p in loyiha.pipelinelar.items():
        print(f"\n  {Rang.QALIN}{nomi}{Rang.RESET}")
        try:
            tartib = p.topological_tartib()
        except RuntimeError as e:
            xato(str(e))
            continue
        for i, n in enumerate(tartib):
            ulagich = "└─" if i == len(tartib) - 1 else "├─"
            print(f"    {ulagich} {Rang.HAVO_RANG}{n.nomi}{Rang.RESET}: "
                  f"{', '.join(n.inputs)} → {', '.join(n.outputs)}")
            print(f"       {Rang.KULRANG}{n.izoh}{Rang.RESET}")
 
 
def natijani_korsatish(loyiha: Loyiha) -> None:
    boshliq("YAKUNIY HISOBOT")
    try:
        yakuniy = loyiha.catalog.yuklash("yakuniy")
    except KeyError:
        ogohlantirish("Hozircha hisobot yo'q. Avval pipeline'ni ishga tushiring.")
        return
    print(f"  Tayyorladi : {yakuniy['tayyorladi']}")
    print(f"  Vaqt       : {yakuniy['vaqt']}")
    print(f"  Umumiy savdo summasi : "
          f"{Rang.YASHIL}{yakuniy['umumiy_savdo_summasi']:>15,} so'm{Rang.RESET}")
    print(f"  Eng yaxshi shahar    : {Rang.YASHIL}{yakuniy['eng_yaxshi_shahar']}{Rang.RESET}")
    print(f"  Eng daromadli mahsulot: {Rang.YASHIL}{yakuniy['eng_daromadli_mahsulot']}{Rang.RESET}")
    print()
    print(f"  {Rang.KULRANG}Shaharlar (TOP 5):{Rang.RESET}")
    for s in yakuniy["shahar_jadvali"][:5]:
        ustki = s["umumiy_summa"] // 100_000
        bar = "█" * min(ustki, 40)
        print(f"    {s['shahar']:<12} {s['umumiy_summa']:>12,} so'm  "
              f"{Rang.HAVO_RANG}{bar}{Rang.RESET}")
    print()
    print(f"  {Rang.KULRANG}Mahsulotlar (TOP 5):{Rang.RESET}")
    for m in yakuniy["mahsulot_jadvali"][:5]:
        print(f"    {m['mahsulot']:<14} {m['daromad']:>12,} so'm "
              f"({m['umumiy_soni']} dona)")
 
 
def menyu_korsatish() -> None:
    print()
    print(f"{Rang.HAVO_RANG}┌─────────────────────────────────────────────┐{Rang.RESET}")
    print(f"{Rang.HAVO_RANG}│{Rang.RESET}  {Rang.QALIN}KEDRO DEMO — TATU 964-21{Rang.RESET}                   {Rang.HAVO_RANG}│{Rang.RESET}")
    print(f"{Rang.HAVO_RANG}├─────────────────────────────────────────────┤{Rang.RESET}")
    bandlar = [
        ("1", "Data Catalog ko'rish"),
        ("2", "Parameters ko'rish"),
        ("3", "Pipeline'larni ko'rish (DAG)"),
        ("4", "data_processing pipeline'ni ishga tushirish"),
        ("5", "reporting pipeline'ni ishga tushirish"),
        ("6", "TO'LIQ pipeline'ni ishga tushirish"),
        ("7", "Pipeline slicing (qism bajarish)"),
        ("8", "Yakuniy hisobotni ko'rish"),
        ("9", "Parametr o'zgartirish"),
        ("10", "Catalog'dan dataset ko'rsatish"),
        ("0", "Chiqish"),
    ]
    for kod, matn in bandlar:
        print(f"{Rang.HAVO_RANG}│{Rang.RESET}  {Rang.SARIQ}{kod:>2}{Rang.RESET}. {matn:<40} {Rang.HAVO_RANG}│{Rang.RESET}")
    print(f"{Rang.HAVO_RANG}└─────────────────────────────────────────────┘{Rang.RESET}")
 
 
def kiritish(savol: str, default: str | None = None) -> str:
    qoshimcha = f" [{default}]" if default else ""
    javob = input(f"{Rang.SARIQ}? {savol}{qoshimcha}: {Rang.RESET}").strip()
    if not javob and default is not None:
        return default
    return javob
 
 
def asosiy_sikl() -> None:
    loyiha = Loyiha()
    boshliq("KEDRO DEMO — katta ma'lumotlar loyihalarini tashkil qilish")
    ma_lumot(
        "Bu ilova Kedro freymworkining asosiy tushunchalarini namoyish "
        "etadi: Data Catalog, Node, Pipeline, DAG, Parameters va Slicing."
    )
    while True:
        menyu_korsatish()
        tanlov = kiritish("Tanlovingiz", default="3")
        try:
            if tanlov == "0":
                muvaffaqiyat("Xayr! Ish yakunlandi.")
                return
            elif tanlov == "1":
                catalog_korsatish(loyiha)
            elif tanlov == "2":
                parametrlarni_korsatish(loyiha)
            elif tanlov == "3":
                pipelinelarni_korsatish(loyiha)
            elif tanlov == "4":
                loyiha.pipelinelar["data_processing"].bajarish(
                    loyiha.catalog, loyiha.parametrlar)
            elif tanlov == "5":
                loyiha.pipelinelar["reporting"].bajarish(
                    loyiha.catalog, loyiha.parametrlar)
            elif tanlov == "6":
                loyiha.pipelinelar["to_liq"].bajarish(
                    loyiha.catalog, loyiha.parametrlar)
            elif tanlov == "7":
                p = loyiha.pipelinelar["to_liq"]
                tartib = [n.nomi for n in p.topological_tartib()]
                ma_lumot("Mavjud nodelar: " + ", ".join(tartib))
                _dan = kiritish("Qaysi node'dan boshlash (Enter — boshidan)") or None
                _gacha = kiritish("Qaysi node'gacha (Enter — oxirigacha)") or None
                p.kesish(_dan, _gacha).bajarish(loyiha.catalog, loyiha.parametrlar)
            elif tanlov == "8":
                natijani_korsatish(loyiha)
            elif tanlov == "9":
                kalit = kiritish("Parametr nomi", default="yozuvlar_soni")
                qiymat = kiritish("Yangi qiymat", default="500")
                if qiymat.isdigit():
                    loyiha.parametrlar[kalit] = int(qiymat)
                else:
                    loyiha.parametrlar[kalit] = qiymat
                muvaffaqiyat(f"Parametr yangilandi: {kalit} = {loyiha.parametrlar[kalit]}")
            elif tanlov == "10":
                nomi = kiritish("Dataset nomi", default="toza_savdo")
                try:
                    qiymat = loyiha.catalog.yuklash(nomi)
                    if isinstance(qiymat, list):
                        muvaffaqiyat(f"{len(qiymat)} ta yozuv. Birinchi 10 tasi:")
                        for q in qiymat[:10]:
                            print(f"  {q}")
                    else:
                        print(json.dumps(qiymat, ensure_ascii=False, indent=2)[:1500])
                except KeyError as e:
                    xato(str(e))
            else:
                xato("Bunday tanlov yo'q.")
        except KeyboardInterrupt:
            print()
            muvaffaqiyat("Foydalanuvchi to'xtatdi. Xayr!")
            return
        except Exception as e:
            xato(f"Xato yuz berdi: {e}")
 
 
if __name__ == "__main__":
    try:
        asosiy_sikl()
    except KeyboardInterrupt:
        print()
        print("Chiqish.")
