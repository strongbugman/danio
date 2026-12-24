# Signal

Danio support signal during instance's life cycle, all sql operation interact with model instance (receive or return instance as param) will call those signal method:

* after_read - called after the instance has been read from database

    `async def after_read(self) -> None`

* before_create - called before the instance has been created to database
* after_create - called after the instance has been created to database
* before_update
* after_update
* before_delete
* after_delete
* before_save - called by `before_create` and `before_update`
* after_save - called by `after_create` and `after_update`

Changes made in `before_create`, `before_update` and `before_save` will be saved to database, eg:
```python
@danio.model
class User(danio.Model):
    name: danio.Col[str] = danio.col()

    async def before_save(self):
        await super().before_save()
        self.name = self.name.strip()
```

Special signal:

* after_init - called after the instance has been init (call by `__post_init__` actually)

    `def after_init(self) -> None`

eg:
```python
count = 0
@danio.model
class Pet(danio.Model):
    name: danio.Col[str] = danio.col()
    age: danio.Col[int] = danio.col()
    code: str = ""

    def after_init(self):
        super().after_init()
        self.code = f"{self.name}_{self.age}"
    
    async def after_create(self):
        global count
        await super().after_create()
        count += 1
    
    async def after_delete(self):
        global count
        await super().after_delete()
        count -= 1
```