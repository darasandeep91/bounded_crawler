import asyncio
from typing import Dict

import aiohttp
from bs4 import BeautifulSoup

from input import Input_request

parsed_links_set = set()
queue = asyncio.Queue()
nested_depth = 0


async def crawler(request: Input_request):
    queue.put_nowait(request.starting_url)
    while not queue.empty():
        if len(parsed_links_set) <= request.max_urls_to_crawl:
            urls_parsed = await crawl_urls(request.max_concurrent_requests)
            for url_psd in urls_parsed:
                [parsed_links_set.add(url) for url in url_psd.keys()]
                [await queue.put(url) for url in url_psd.keys()]
                print(len(parsed_links_set))
        else:
            print(f"len(parsed_links_set) = {len(parsed_links_set)}")
            break
    print(len(parsed_links_set))


async def crawl_urls(max_crawlers) -> list[Dict[str, str]]:
    coroutines = []
    for _ in range(max_crawlers):
        if queue.empty():
            break
        url = await queue.get()
        if url is None:
            queue.task_done()
            break
        if url in parsed_links_set:
            queue.task_done()
            continue
        coroutines.append(asyncio.create_task(crawl_url(url)))

    if not coroutines:
        return []

    html_response = await asyncio.gather(*coroutines)
    thread_tasks = [asyncio.to_thread(parse_for_links, html) for html in html_response]
    links_parsed_dict = await asyncio.gather(*thread_tasks)
    return links_parsed_dict


async def crawl_url(url: str):
    print(f"crawling {url}")
    async with aiohttp.ClientSession() as session:
        resp = await  session.get(url)
        html_content = await resp.text()
        return html_content


def parse_for_links(html: str):
    links_with_text = {}
    soup = BeautifulSoup(html, 'html.parser')
    links = soup.find_all('a')
    for link in links:
        links_with_text[link['href']] = link.get_text()
    return links_with_text


if __name__ == "__main__":
    request = Input_request(
        starting_url="https://buffingtonhomesar.com/"
    )
    asyncio.run(crawler(request))
