#!/usr/bin/env python3
"""
streamctl - Stream management CLI
"""
import sys
import argparse
import logging
from typing import Optional, List, Dict, Any
from streamctl.core.engine import StreamEngine
from streamctl.protocols import ProtocolRegistry
from streamctl.monitoring import MetricsCollector
from streamctl.config import ConfigLoader

logger = logging.getLogger(__name__)

class StreamCLI:
    """Main CLI application controller"""
    
    def __init__(self):
        self.engine = StreamEngine()
        self.registry = ProtocolRegistry()
        self.metrics = MetricsCollector()
        self.config = ConfigLoader()
        
    def setup_logging(self, level: str = "INFO"):
        """Configure logging output"""
        log_level = getattr(logging, level.upper(), logging.INFO)
        logging.basicConfig(
            level=log_level,
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
        
    def parse_connection_string(self, conn_str: str) -> Dict[str, Any]:
        """Parse protocol://host:port/resource connection strings"""
        if "://" not in conn_str:
            raise ValueError(f"Invalid connection string: {conn_str}")
            
        protocol, rest = conn_str.split("://", 1)
        
        if "/" in rest:
            host_port, resource = rest.split("/", 1)
        else:
            host_port = rest
            resource = ""
            
        if ":" in host_port:
            host, port = host_port.rsplit(":", 1)
            port = int(port)
        else:
            host = host_port
            port = self.registry.get_default_port(protocol)
            
        return {
            "protocol": protocol,
            "host": host,
            "port": port,
            "resource": resource
        }
        
    def monitor_command(self, args):
        """Monitor stream activity"""
        conn = self.parse_connection_string(args.stream)
        protocol = self.registry.get_protocol(conn["protocol"])
        
        logger.info(f"Monitoring {conn['protocol']} stream: {conn['resource']}")
        
        with protocol.connect(conn["host"], conn["port"]) as client:
            monitor = self.metrics.create_monitor(client, conn["resource"])
            monitor.start(
                interval=args.interval,
                metrics=args.metrics.split(",") if args.metrics else None
            )
            
            try:
                monitor.display_loop()
            except KeyboardInterrupt:
                logger.info("Monitoring stopped")
                monitor.stop()
                
    def transform_command(self, args):
        """Transform and forward streams"""
        input_conn = self.parse_connection_string(args.input)
        output_conn = self.parse_connection_string(args.output)
        
        logger.info(f"Transforming {input_conn['protocol']} -> {output_conn['protocol']}")
        
        transformer = self.engine.create_transformer(
            input_conn=input_conn,
            output_conn=output_conn,
            filter_expr=args.filter,
            transform_func=args.transform,
            batch_size=args.batch_size
        )
        
        transformer.run()
        
    def groups_command(self, args):
        """Manage consumer groups"""
        conn = self.parse_connection_string(args.stream)
        protocol = self.registry.get_protocol(conn["protocol"])
        
        with protocol.connect(conn["host"], conn["port"]) as client:
            if args.action == "list":
                groups = client.list_consumer_groups()
                for group in groups:
                    print(f"{group['name']}: {group['members']} members, lag: {group['lag']}")
            elif args.action == "create":
                client.create_consumer_group(args.group_name)
                logger.info(f"Created consumer group: {args.group_name}")
            elif args.action == "delete":
                client.delete_consumer_group(args.group_name)
                logger.info(f"Deleted consumer group: {args.group_name}")
                
    def run(self, argv: Optional[List[str]] = None):
        """Main entry point"""
        parser = argparse.ArgumentParser(
            description="Stream management CLI",
            formatter_class=argparse.RawDescriptionHelpFormatter
        )
        
        parser.add_argument(
            "--log-level",
            default="INFO",
            choices=["DEBUG", "INFO", "WARNING", "ERROR"],
            help="Set logging level"
        )
        
        subparsers = parser.add_subparsers(dest="command", help="Available commands")
        
        # Monitor command
        monitor_parser = subparsers.add_parser("monitor", help="Monitor stream activity")
        monitor_parser.add_argument("stream", help="Stream connection string")
        monitor_parser.add_argument("--interval", type=int, default=5, help="Update interval in seconds")
        monitor_parser.add_argument("--metrics", help="Comma-separated metrics to display")
        
        # Transform command
        transform_parser = subparsers.add_parser("transform", help="Transform and forward streams")
        transform_parser.add_argument("--input", required=True, help="Input stream connection")
        transform_parser.add_argument("--output", required=True, help="Output stream connection")
        transform_parser.add_argument("--filter", help="Filter expression")
        transform_parser.add_argument("--transform", help="Transform function")
        transform_parser.add_argument("--batch-size", type=int, default=100, help="Batch size")
        
        # Groups command
        groups_parser = subparsers.add_parser("groups", help="Manage consumer groups")
        groups_parser.add_argument("action", choices=["list", "create", "delete"])
        groups_parser.add_argument("stream", help="Stream connection string")
        groups_parser.add_argument("--group-name", help="Consumer group name")
        
        args = parser.parse_args(argv)
        self.setup_logging(args.log_level)
        
        if not args.command:
            parser.print_help()
            return 1
            
        try:
            if args.command == "monitor":
                self.monitor_command(args)
            elif args.command == "transform":
                self.transform_command(args)
            elif args.command == "groups":
                self.groups_command(args)
        except Exception as e:
            logger.error(f"Command failed: {e}", exc_info=True)
            return 1
            
        return 0

def main():
    cli = StreamCLI()
    sys.exit(cli.run())

if __name__ == "__main__":
    main()
