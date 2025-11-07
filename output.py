from dataclasses import dataclass
from typing import Dict


@dataclass
class PageDetail:
    status: int
    title: str
    links: list[str]


@dataclass
class OutputResponse:
    crawled_urls: int
    depth_exceeded: bool
    pages = Dict[str, PageDetail]
