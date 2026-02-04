#!/usr/bin/env python3
import click
import sys
import os
import threading
import time

@click.group()
def cli():
    """E-commerce Data Pipeline System"""
    pass

@cli.command()
@click.option('--count', default=10, help='Number of products to send')
def shop_api(count):
    """Start SHOP API emulator"""
    from shop_api import main as shop_main
    shop_main(count)

@cli.command()
def client():
    """Start CLIENT API interactive interface"""
    from client_api import main as client_main
    client_main()

@cli.command()
def start_all():
    """Start all components"""
    print("Starting all components...")
    # Запуск всех компонентов системы
    # ... код запуска ...

if __name__ == "__main__":
    cli()