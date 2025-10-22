create table train (
    train_id CHAR(4) primary key
);
alter table journey add train_id CHAR(4) not null references train (train_id);
create index idx_train_id on journey (train_id);
