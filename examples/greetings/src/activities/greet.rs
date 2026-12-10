//! `GreetActivities`: stores greetings in the database.

use std::sync::Arc;

use parton_sea_orm::SeaOrmSlice;
use sandwich::Loaf;
use sea_orm::{ActiveModelTrait, Set};
use temporalio_macros::activities;
use temporalio_sdk::activities::{ActivityContext, ActivityError};

use crate::entities::greeting;
use crate::workflows::GreetInput;

/// Activities get the `Loaf` from the slice that registers them, and reach
/// the database through it.
pub struct GreetActivities {
    loaf: Loaf,
}

impl GreetActivities {
    pub fn new(loaf: Loaf) -> Self {
        GreetActivities { loaf }
    }
}

#[activities]
impl GreetActivities {
    #[activity]
    pub async fn store_greeting(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: GreetInput,
    ) -> Result<String, ActivityError> {
        let db = SeaOrmSlice::from_loaf(&self.loaf)?;
        let message = format!("Hello, {}!", input.name);
        greeting::ActiveModel {
            name: Set(input.name),
            message: Set(message.clone()),
            workflow_id: Set(input.workflow_id),
            ..Default::default()
        }
        .insert(&db)
        .await?;
        Ok(message)
    }
}
