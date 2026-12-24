class StorageLevel:
    """Donde se guarda lo que se recuerda: disco, memoria, y si se comprime."""
    def __init__(self, useDisk, useMemory, useOffHeap, deserialized, replication=1):
        self.useDisk, self.useMemory, self.useOffHeap, self.deserialized, self.replication = useDisk, useMemory, useOffHeap, deserialized, replication

    def __repr__(self): return f"StorageLevel({self.useDisk}, {self.useMemory}, {self.useOffHeap}, {self.deserialized}, {self.replication})"

    def __str__(self):
        return ("Disk " if self.useDisk else "") + ("Memory " if self.useMemory else "") + ("OffHeap " if self.useOffHeap else "") + (
            "Deserialized " if self.deserialized else "Serialized ") + f"{self.replication}x Replicated"

    def __eq__(self, o): return isinstance(o, StorageLevel) and vars(self) == vars(o)
    def __hash__(self): return hash(repr(self))


for _n, _v in {"NONE": (False, False, False, False), "DISK_ONLY": (True, False, False, False), "DISK_ONLY_2": (True, False, False, False, 2), "DISK_ONLY_3": (True, False, False, False, 3),
               "MEMORY_ONLY": (False, True, False, False), "MEMORY_ONLY_2": (False, True, False, False, 2), "MEMORY_AND_DISK": (True, True, False, False),
               "MEMORY_AND_DISK_2": (True, True, False, False, 2), "OFF_HEAP": (True, True, True, False), "MEMORY_AND_DISK_DESER": (True, True, False, True)}.items():
    setattr(StorageLevel, _n, StorageLevel(*_v))
