import asyncio
import sys
import yaml
import argparse


@asyncio.coroutine
def build(versions_file, args, *, loop):

    with open(versions_file) as f:
        config = yaml.safe_load(f) or {}

    if not isinstance(config, dict):
        raise ValueError("Docker configuration must be a mapping")
    image_name = config.get("image_name")
    versions = config.get("versions")
    if not isinstance(image_name, str) or not image_name.strip():
        raise ValueError("Docker configuration requires a non-empty image_name")
    if not isinstance(versions, list) or not versions:
        raise ValueError("Docker configuration requires a non-empty versions list")

    for action in args.actions:
        procs = []
        for version_map in versions:
            if not isinstance(version_map, dict):
                raise ValueError("Each Docker version entry must be a mapping")
            if set(version_map) != {"kafka", "scala"}:
                raise ValueError("Each Docker version entry must contain only kafka and scala")
            kafka_version = version_map["kafka"]
            scala_version = version_map["scala"]
            if not all(isinstance(value, str) and value.strip()
                       for value in (kafka_version, scala_version)):
                raise ValueError("Kafka and Scala versions must be non-empty strings")
            command = [
                "make",
                "docker-{}".format(action),
                "IMAGE_NAME={}".format(image_name),
                "KAFKA_VERSION={}".format(kafka_version),
                "SCALA_VERSION={}".format(scala_version),
            ]
            proc = yield from asyncio.create_subprocess_exec(*command, loop=loop)
            procs.append(proc.wait())

        res = yield from asyncio.gather(*procs, loop=loop)
        if any(res):  # If any of statuses are not 0 return right away
            return res
    return res


if __name__ == '__main__':
    loop = asyncio.get_event_loop()

    parser = argparse.ArgumentParser(
        description='Build and push images in parallel.')
    parser.add_argument(
            'actions', metavar='action', nargs='+', choices=('build', 'push'),
            help='Actions to take: build, push')

    args = parser.parse_args()

    statuses = loop.run_until_complete(build('config.yml', args, loop=loop))
    loop.close()
    sys.exit(max(statuses))
