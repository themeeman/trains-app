CREATE VIEW journey_leg_train AS
SELECT journey_leg.*, journey.train_id
FROM journey_leg
INNER JOIN journey on journey_leg.rid = journey.rid;