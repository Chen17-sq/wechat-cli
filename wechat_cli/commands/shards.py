"""Report shard coverage without emitting paths or chat data."""

import click

from ..output.formatter import output_json


def require_message_table(ctx, chat):
    if chat["db_path"]:
        return
    if chat.get("table_failures"):
        for failure in chat["table_failures"]:
            click.echo(f"failure: {failure}", err=True)
    else:
        click.echo(f"找不到 {chat['display_name']} 的消息记录", err=True)
    ctx.exit(1)


def warn_failures(failures):
    if failures:
        click.echo("failure: 部分消息无法读取，结果可能不完整。", err=True)


def warn_partial(report):
    if report["state"] == "unknown":
        click.echo("warning: 无法确认消息分库清单，查询结果可能不完整。", err=True)
    elif report["state"] == "gap":
        ids = sorted(report["unlisted"] + report["absent"])
        click.echo(f"warning: 消息分库 {ids} 未参与查询，结果可能不完整。", err=True)
    if not report["persisted"]:
        click.echo("warning: 本次未保存分库登记信息。", err=True)


@click.command("shards")
@click.option("--check", is_flag=True, help="只核对读取器已选分库的消息表结构")
@click.option("--format", "fmt", default="json", type=click.Choice(["json", "text"]))
@click.pass_context
def shards(ctx, check, fmt):
    """重新扫描当前账号的消息分库并显示登记情况。"""
    inventory = ctx.obj.message_shards
    data = inventory.check(ctx.obj.cache) if check else inventory.report
    if fmt == "json":
        output_json(data)
        return
    labels = {
        "registered": "已登记",
        "new": "本次新增",
        "present": "磁盘现有",
        "listed": "读取器已选择",
        "unlisted": "已发现但读取器未选择",
        "absent": "曾登记但当前未找到",
        "readable": "已核对消息表结构",
        "unverified": "表结构未通过核对",
    }
    for key, label in labels.items():
        if key in data:
            click.echo(f"{label}  {', '.join(map(str, data[key])) or '无'}")
    if data["state"] == "unknown":
        click.echo("无法确认当前消息分库。")
    if not data["persisted"]:
        click.echo("未能保存登记信息，下次启动时会重新扫描。")
