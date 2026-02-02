package models;

public class Entity {
    private final EntityID id;
    private final String name;
    private final String idAddress;

    public Entity(EntityID id, String name, String idAddress) {
        this.id = id;
        this.name = name;
        this.idAddress = idAddress;
    }
}
