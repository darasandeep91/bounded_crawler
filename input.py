from dataclasses import dataclass


@dataclass
class Input_request():
    starting_url: str
    max_urls_to_crawl: int = 500
    max_depth: int = 3
    max_concurrent_requests: int = 50
