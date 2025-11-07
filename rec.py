import asyncio
from typing import Dict, Set, Tuple
import aiohttp
from bs4 import BeautifulSoup
from urllib.parse import urljoin, urldefrag, urlparse


class Crawler:
    def __init__(
        self,
        seed_urls: Set[str],
        max_urls: int = 100,
        max_depth: int = 3,
        max_concurrent: int = 5,
    ):
        self.visited: Set[str] = set()
        self.queue: asyncio.Queue[Tuple[str, int]] = asyncio.Queue()
        self.max_urls = max_urls
        self.max_depth = max_depth
        self.max_concurrent = max_concurrent
        self.seed_urls = seed_urls
        self.semaphore = asyncio.Semaphore(max_concurrent)

    async def start(self):
        for url in self.seed_urls:
            await self.queue.put((url, 0))

        workers = [asyncio.create_task(self.worker_loop()) for _ in range(self.max_concurrent)]

        await self.queue.join()  # Wait until queue is empty and all tasks done

        # # Cancel workers gracefully
        for w in workers:
            w.cancel()
        await asyncio.gather(*workers, return_exceptions=True)

        print(f"Crawling complete: visited {len(self.visited)} URLs.")

    async def worker_loop(self):
        async with aiohttp.ClientSession() as session:
            while True:
                try:
                    url, depth = await asyncio.wait_for(self.queue.get(), timeout=30)
                except asyncio.TimeoutError:
                    # No new URLs, exit worker
                    break

                try:
                    print(f"Crawling {url}: depth {depth}")
                    print(f"visited ursl {len(self.visited)}")
                    if url in self.visited or depth > self.max_depth or len(self.visited) >= self.max_urls:
                        continue  # Skip processing, but still call task_done below

                    # Respect max_urls budget
                    if len(self.visited) >= self.max_urls:
                        break

                    async with self.semaphore:
                        html = await self.fetch(session, url)

                    self.visited.add(url)

                    print(f"Crawled: {url} at depth {depth} ({len(self.visited)} total)")

                    if depth < self.max_depth:
                        links = self.extract_links(url, html)
                        for link in links:
                            if link not in self.visited:
                                await self.queue.put((link, depth + 1))

                except Exception as e:
                    print(f"Failed {url}: {e}")
                    self.visited.add(url)  # Mark as visited to not retry infinitely

                finally:
                    self.queue.task_done()

    async def fetch(self, session: aiohttp.ClientSession, url: str) -> str:
        async with session.get(url, timeout=10) as resp:
            resp.raise_for_status()
            return await resp.text()

    def extract_links(self, base_url: str, html: str) -> Set[str]:
        soup = BeautifulSoup(html, "html.parser")
        links = set()
        for a in soup.find_all("a", href=True):
            href = a.attrs["href"]
            href, _ = urldefrag(href)  # remove fragment
            abs_url = urljoin(base_url, href)
            parsed_url = urlparse(abs_url)
            if parsed_url.scheme in ("http", "https"):
                links.add(abs_url)
        print(f"length of links: {len(links)}")
        return links


if __name__ == "__main__":
    seed_set = {"https://buffingtonhomesar.com/"}

    crawler = Crawler(seed_set, max_urls=500, max_depth=3, max_concurrent=5)
    asyncio.run(crawler.start())
