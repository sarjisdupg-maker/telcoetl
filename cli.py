import click
import logging
import sys
import os
from active.pipeline import ETLPipeline
from active.batch_runner import run_batch
from active.config import DEFAULT_STRATEGY

@click.group()
@click.option('--log', default='INFO', help='Logging level (DEBUG, INFO, etc.)')
def cli(log):
    """Unified ETL Pipeline CLI"""
    logging.basicConfig(
        level=getattr(logging, log.upper()),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )

@cli.command()
@click.option('--file', required=True, type=click.Path(exists=True), help='Path to source CSV file')
@click.option('--table', required=True, help='Target Oracle table name')
@click.option('--strategy', default=DEFAULT_STRATEGY, type=click.Choice(['MODERN', 'LEGACY']), 
              help=f'Processing strategy (default: {DEFAULT_STRATEGY})')
@click.option('--config', default='csv/config.yml', help='Path to config.yml for dynamic updates')
def single(file, table, strategy, config):
    """Process a single CSV file"""
    click.echo(f"Processing single file: {file} -> {table} ({strategy})")
    try:
        pipeline = ETLPipeline(strategy=strategy)
        result = pipeline.run(file, table, config_path=config)
        
        click.echo("\n" + "="*40)
        click.echo("PIPELINE EXECUTION COMPLETE")
        click.echo("="*40)
        for k, v in result.items():
            click.echo(f"{k.capitalize()}: {v}")
        click.echo("="*40)
    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)

@cli.command()
@click.option('--dir', 'directory', required=True, type=click.Path(exists=True, file_okay=False), 
              help='Directory containing CSV files to process')
@click.option('--config', default='csv/config.yml', help='Path to config.yml (default: csv/config.yml)')
@click.option('--strategy', type=click.Choice(['MODERN', 'LEGACY']), help='Override default strategy')
def batch(directory, config, strategy):
    """Process a folder of CSV files using config.yml"""
    click.echo(f"Batch processing directory: {directory} (Config: {config})")
    try:
        results = run_batch(directory, config_yml_path=config, strategy=strategy)
        
        click.echo("\n" + "="*60)
        click.echo("BATCH PROCESS COMPLETE")
        click.echo("="*60)
        for res in results:
            status = res['status'].upper()
            filename = res['file']
            if status == 'SUCCESS':
                click.echo(f"✅ {filename}: {res['result'].get('rows', 0)} rows processed ({res['result'].get('strategy')})")
            else:
                click.echo(f"❌ {filename}: FAILED - {res.get('error')}")
        click.echo("="*60)
    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)

if __name__ == '__main__':
    cli()
